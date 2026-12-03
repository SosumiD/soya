import time
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Gauge, start_http_server
from common import BROKER, GROUP, TOPIC


def update_lag(client,gauge):
    metadata = client.list_topics(TOPIC,timeout=3)
    partitions = [TopicPartition(TOPIC,p) for p in metadata.topics[TOPIC].partitions]
    for tp in client.committed(partitions,timeout=3):
        low, high = client.get_watermark_offsets(tp,timeout=3)
        gauge.labels(str(tp.partition)).set(max(0,high-(tp.offset if tp.offset>=0 else low)))

if __name__ == '__main__':
    gauge=Gauge('consumer_lag','Latest minus committed offset',['partition'])
    client=Consumer({'bootstrap.servers':BROKER,'group.id':GROUP,'enable.auto.commit':False})
    start_http_server(8001)
    while True:
        try: update_lag(client,gauge)
        except Exception as e: print(e,flush=True)
        time.sleep(5)
