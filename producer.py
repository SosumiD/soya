import argparse
import json
import uuid
from datetime import datetime, timezone
from confluent_kafka import Producer
from common import *


def send(events,version=2):
    topics()
    schema_id,schema=register()[version-1]
    producer=Producer({'bootstrap.servers':BROKER,'acks':'all'})
    failures=[]
    for event in events:
        event={'event_id':str(uuid.uuid4()),'timestamp':datetime.now(timezone.utc).isoformat(timespec="milliseconds"),**event}
        producer.produce(TOPIC,encode(event,schema_id,schema),on_delivery=lambda err,m: failures.append(err) if err else None)
        print(json.dumps(event),flush=True)
    if producer.flush(15) or failures: raise RuntimeError('Delivery failed')

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('event',help='JSON object or array')
    parser.add_argument('--version',type=int,choices=[1,2],default=2)
    args=parser.parse_args()
    events=json.loads(args.event)
    send(events if isinstance(events,list) else [events],args.version)
