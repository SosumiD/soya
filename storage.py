import json
from datetime import datetime
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, BatchType
from common import retry


def connect():
    cluster = Cluster(['cassandra-1','cassandra-2','cassandra-3'], connect_timeout=10)
    session = cluster.connect()
    if len([h for h in cluster.metadata.all_hosts() if h.is_up]) < 2:
        cluster.shutdown()
        raise RuntimeError('Waiting for Cassandra quorum')
    session.execute("CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication = {'class':'NetworkTopologyStrategy','datacenter1':3}")
    session.set_keyspace('warehouse')
    session.default_consistency_level = ConsistencyLevel.QUORUM
    for table, columns in {
        'inventory_by_product_zone':'product_id text, zone_id text, available_quantity int, reserved_quantity int, supplier_id text, PRIMARY KEY (product_id, zone_id)',
        'inventory_by_zone':'zone_id text, product_id text, available_quantity int, reserved_quantity int, supplier_id text, PRIMARY KEY (zone_id, product_id)',
        'inventory_by_product':'product_id text PRIMARY KEY, total_available int, total_reserved int, last_event timestamp',
        'orders':'order_id text PRIMARY KEY, status text, items text, last_event timestamp',
        'processed_events':'event_id text PRIMARY KEY, event_type text, supplier_id text, outcome text'
    }.items():
        session.execute(f'CREATE TABLE IF NOT EXISTS {table} ({columns})')
    return session


def required(value, name):
    if not value:
        raise ValueError(f'Missing {name}')
    return value


def process(db, e):
    eid = required(e['event_id'], 'event_id')
    kind = e['event_type']
    if db.execute('SELECT event_id FROM processed_events WHERE event_id=%s', (eid,)).one():
        return 'duplicate'
    stamp = datetime.fromisoformat(e['timestamp'].replace('Z','+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('Timestamp must include timezone')
    stamp = stamp.replace(tzinfo=None) if stamp.utcoffset().total_seconds() == 0 else datetime.utcfromtimestamp(stamp.timestamp())
    stamp = stamp.replace(microsecond=(stamp.microsecond // 1000) * 1000)
    changes = {}
    products = {}
    order = None
    batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
    supplier = e.get('supplier_id') if e['schema_version'] == 2 else None

    def load(p):
        required(p, 'product_id')
        if p not in products:
            total = db.execute('SELECT * FROM inventory_by_product WHERE product_id=%s',(p,)).one()
            products[p] = total
        return products[p]

    def change(p,z,a=0,r=0,count=None,received=False):
        required(z,'zone_id')
        load(p)
        key = (p,z)
        if key not in changes:
            row = db.execute('SELECT * FROM inventory_by_product_zone WHERE product_id=%s AND zone_id=%s',key).one()
            old = (row.available_quantity,row.reserved_quantity,row.supplier_id) if row else (0,0,None)
            changes[key] = [old, list(old)]
        current = changes[key][1]
        current[0] = count if count is not None else current[0]+a
        current[1] += r
        if min(current[:2]) < 0:
            raise ValueError('Insufficient inventory')
        if received:
            current[2] = supplier

    def finish(outcome):
        batch.add('INSERT INTO processed_events (event_id,event_type,supplier_id,outcome) VALUES (%s,%s,%s,%s)',(eid,kind,supplier,outcome))
        db.execute(batch)
        return outcome

    p,z,q = e['product_id'],e['zone_id'],e['quantity']
    if kind in ('ORDER_CREATED','ORDER_COMPLETED'):
        oid = required(e['order_id'],'order_id')
        existing = db.execute('SELECT * FROM orders WHERE order_id=%s',(oid,)).one()
        if existing and existing.last_event >= stamp:
            return finish('stale')
        if kind == 'ORDER_CREATED':
            if existing or not e['items']:
                raise ValueError('Order already exists or has no items')
            items = e['items']
        else:
            if not existing or existing.status != 'CREATED':
                raise ValueError('Order not open')
            items = json.loads(existing.items)
        for item in items:
            load(item['product_id'])
        order = (oid,'CREATED' if kind=='ORDER_CREATED' else 'COMPLETED',json.dumps(items),stamp)
    else:
        load(p)
    if any(row and row.last_event >= stamp for row in products.values()):
        return finish('stale')
    if order:
        for item in items:
            n = item['quantity']
            if n <= 0:
                raise ValueError('Invalid order quantity')
            change(item['product_id'],item['zone_id'], -n if kind=='ORDER_CREATED' else 0, n if kind=='ORDER_CREATED' else -n)
        batch.add('INSERT INTO orders (order_id,status,items,last_event) VALUES (%s,%s,%s,%s)',order)
    else:
        if q < 0 or (q == 0 and kind != 'INVENTORY_COUNTED'):
            raise ValueError(f'Invalid quantity: {q}')
        if kind == 'PRODUCT_RECEIVED': change(p,z,q,received=True)
        elif kind == 'PRODUCT_SHIPPED': change(p,z,-q)
        elif kind == 'PRODUCT_RESERVED': change(p,z,-q,q)
        elif kind == 'PRODUCT_RELEASED': change(p,z,q,-q)
        elif kind == 'INVENTORY_COUNTED': change(p,z,count=q)
        elif kind == 'PRODUCT_MOVED':
            if e['from_zone'] == e['to_zone']: raise ValueError('Same zone')
            change(p,e['from_zone'],-q)
            change(p,e['to_zone'],q)
        else: raise ValueError('Unknown event type')
    for (p,z),(old,new) in changes.items():
        batch.add('INSERT INTO inventory_by_product_zone (product_id,zone_id,available_quantity,reserved_quantity,supplier_id) VALUES (%s,%s,%s,%s,%s)',(p,z,*new))
        batch.add('INSERT INTO inventory_by_zone (zone_id,product_id,available_quantity,reserved_quantity,supplier_id) VALUES (%s,%s,%s,%s,%s)',(z,p,*new))
    for p,row in products.items():
        a,r = (row.total_available,row.total_reserved) if row else (0,0)
        for (pid,z),(old,new) in changes.items():
            if pid==p:
                a += new[0]-old[0]
                r += new[1]-old[1]
        batch.add('INSERT INTO inventory_by_product (product_id,total_available,total_reserved,last_event) VALUES (%s,%s,%s,%s)',(p,a,r,stamp))
    return finish('processed')
