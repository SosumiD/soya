import base64
import json
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from confluent_kafka import Consumer, Producer, KafkaException
from prometheus_client import Counter, Histogram, Gauge, generate_latest
from cassandra import DriverException
from common import *
from storage import connect, process

processed = Counter('events_processed_total','Successfully processed events',['event_type'])
duration = Histogram('event_processing_duration_seconds','Processing duration')
errors = Counter('cassandra_write_errors_total','Failed Cassandra writes')
lag = Gauge('consumer_lag','Latest minus committed offset',['partition'])
db = None
consumer = None

class HTTP(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/health':
            try:
                if db is None or consumer is None: raise RuntimeError('Starting')
                db.execute('SELECT * FROM inventory_by_product LIMIT 1', timeout=3)
                AdminClient({'bootstrap.servers':BROKER}).list_topics(TOPIC,timeout=3)
                status, body = 200,b'OK'
            except Exception:
                status, body = 503,b'Unavailable'
        elif self.path == '/metrics':
            status, body = 200,generate_latest()
        else:
            status, body = 404,b'Not found'
        self.send_response(status)
        self.send_header('Content-Type','text/plain; charset=utf-8')
        self.end_headers()
        self.wfile.write(body)


def main():
    global db, consumer
    Thread(target=ThreadingHTTPServer(('0.0.0.0',8000),HTTP).serve_forever,daemon=True).start()
    topics()
    register()
    db = retry(connect)
    consumer = Consumer({'bootstrap.servers':BROKER,'group.id':GROUP,'enable.auto.commit':False,'auto.offset.reset':'earliest','max.poll.interval.ms':900000})
    producer = Producer({'bootstrap.servers':BROKER,'acks':'all'})
    consumer.subscribe([TOPIC])
    from monitor import update_lag
    while True:
        msg = consumer.poll(1)
        try: update_lag(consumer,lag)
        except Exception: pass
        if msg is None: continue
        if msg.error():
            print(msg.error(),flush=True)
            continue
        event = None
        started = time.monotonic()
        while True:
            try:
                if event is None: event = decode(msg.value())
                outcome = process(db,event)
                if outcome == 'processed': processed.labels(event['event_type']).inc()
                break
            except (ValueError, KeyError, TypeError, EOFError) as exc:
                payload = {'original_event':event if event is not None else {'raw_base64':base64.b64encode(msg.value() or b'').decode()},'error_reason':str(exc),'error_code':'VALIDATION_ERROR','failed_at':datetime.now(timezone.utc).isoformat(),'kafka_metadata':{'partition':msg.partition(),'offset':msg.offset()}}
                def send():
                    failures=[]
                    producer.produce(DLQ,json.dumps(payload).encode(),on_delivery=lambda err,m: failures.append(err) if err else None)
                    if producer.flush(10) or failures: raise RuntimeError('DLQ delivery failed')
                retry(send)
                outcome='dlq'
                break
            except Exception as exc:
                if isinstance(exc,DriverException): errors.inc()
                print('Retry:',exc,flush=True)
                time.sleep(2)
        duration.observe(time.monotonic()-started)
        retry(lambda: consumer.commit(message=msg,asynchronous=False))
        print(json.dumps({'event_id':(event or {}).get('event_id'),'event_type':(event or {}).get('event_type'),'offset':msg.offset(),'partition':msg.partition(),'outcome':outcome}),flush=True)

if __name__ == '__main__': main()
