import io
import json
import struct
import time
import requests
from fastavro import schemaless_reader, schemaless_writer
from confluent_kafka.admin import AdminClient, NewTopic

BROKER = 'kafka:9092'
REGISTRY = 'http://registry:8081'
TOPIC = 'warehouse-events'
DLQ = TOPIC + '-dlq'
GROUP = 'warehouse-state-consumer'
SUBJECT = TOPIC + '-value'


def retry(fn):
    while True:
        try:
            return fn()
        except Exception as e:
            print('waiting:', e, flush=True)
            time.sleep(3)


def topics():
    admin = AdminClient({'bootstrap.servers': BROKER})
    def create():
        existing = admin.list_topics(timeout=5).topics
        for name in (TOPIC, DLQ):
            if name not in existing:
                admin.create_topics([NewTopic(name, 1, 1)])[name].result()
    retry(create)


def register():
    def setup():
        r = requests.put(f'{REGISTRY}/config/{SUBJECT}', json={'compatibility':'BACKWARD'}, timeout=5)
        r.raise_for_status()
        result = []
        for v in (1, 2):
            with open(f'schemas/v{v}.avsc') as f:
                schema = json.load(f)
            r = requests.post(f'{REGISTRY}/subjects/{SUBJECT}/versions', json={'schema':json.dumps(schema)}, timeout=5)
            r.raise_for_status()
            result.append((r.json()['id'], schema))
        return result
    return retry(setup)


def encode(event, schema_id, schema):
    buf = io.BytesIO()
    buf.write(struct.pack('>bI', 0, schema_id))
    schemaless_writer(buf, schema, event)
    return buf.getvalue()


cache = {}
def decode(raw):
    if len(raw) < 5 or raw[0] != 0:
        raise ValueError('Invalid Avro framing')
    schema_id = struct.unpack('>I', raw[1:5])[0]
    if schema_id not in cache:
        r = requests.get(f'{REGISTRY}/schemas/ids/{schema_id}', timeout=5)
        r.raise_for_status()
        cache[schema_id] = json.loads(r.json()['schema'])
    event = schemaless_reader(io.BytesIO(raw[5:]), cache[schema_id])
    event['schema_version'] = 2 if 'supplier_id' in event else 1
    return event
