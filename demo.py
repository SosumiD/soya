import time
import uuid
from datetime import datetime, timezone, timedelta
from producer import send
from storage import connect
from common import retry

suffix = uuid.uuid4().hex[:6]
db = retry(connect)
base = datetime.now(timezone.utc)
index = 0

def event(kind,p=None,z='ZONE-A',q=0,**extra):
    global index
    index += 1
    return {'event_id':str(uuid.uuid4()),'event_type':kind,'product_id':p,'zone_id':z,'quantity':q,'timestamp':(base+timedelta(seconds=index)).isoformat(),**extra}

def submit(e,version=2):
    send([e],version)
    for _ in range(60):
        row=db.execute('SELECT * FROM processed_events WHERE event_id=%s',(e['event_id'],)).one()
        if row: return row
        time.sleep(1)
    raise AssertionError('Event not processed: '+str(e))

def check(p,z,a,r=0):
    row=db.execute('SELECT * FROM inventory_by_product_zone WHERE product_id=%s AND zone_id=%s',(p,z)).one()
    assert (row.available_quantity,row.reserved_quantity)==(a,r),row
    mirror=db.execute('SELECT * FROM inventory_by_zone WHERE zone_id=%s AND product_id=%s',(z,p)).one()
    assert (mirror.available_quantity,mirror.reserved_quantity)==(a,r),mirror

p='SKU-001-'+suffix
submit(event('PRODUCT_RECEIVED',p,q=100)); check(p,'ZONE-A',100)
submit(event('PRODUCT_RESERVED',p,q=30)); check(p,'ZONE-A',70,30)
submit(event('PRODUCT_MOVED',p,q=20,from_zone='ZONE-A',to_zone='ZONE-B')); check(p,'ZONE-A',50,30); check(p,'ZONE-B',20)
submit(event('PRODUCT_SHIPPED',p,q=10)); check(p,'ZONE-A',40,30)
oid='ORDER-'+suffix
submit(event('ORDER_CREATED',order_id=oid,items=[{'product_id':p,'zone_id':'ZONE-A','quantity':15}])); check(p,'ZONE-A',25,45)
submit(event('ORDER_COMPLETED',order_id=oid)); check(p,'ZONE-A',25,30)
submit(event('PRODUCT_RELEASED',p,q=10)); check(p,'ZONE-A',35,20)
submit(event('INVENTORY_COUNTED',p,q=40)); check(p,'ZONE-A',40,20)
print('PASS: all eight event types')
p='SKU-002-'+suffix
e=event('PRODUCT_RECEIVED',p,q=50); submit(e); send([e]); submit(event('PRODUCT_RECEIVED',p,z='ZONE-B',q=1)); check(p,'ZONE-A',50)
row=db.execute('SELECT * FROM inventory_by_product WHERE product_id=%s',(p,)).one(); assert row.total_available==51
print('PASS: duplicate and three tables')
p='SKU-004-'+suffix
submit(event('PRODUCT_RECEIVED',p,q=100)); submit(event('PRODUCT_SHIPPED',p,q=20)); old=event('PRODUCT_RECEIVED',p,q=50,timestamp=base.isoformat()); assert submit(old).outcome=='stale'; check(p,'ZONE-A',80)
print('PASS: stale event')
from confluent_kafka import Consumer
from common import BROKER,DLQ
import json
bad=event('PRODUCT_SHIPPED',p,q=-5)
c=Consumer({'bootstrap.servers':BROKER,'group.id':'demo-'+suffix,'auto.offset.reset':'earliest'}); c.subscribe([DLQ]); send([bad]); submit(event('PRODUCT_RECEIVED',p,q=1)); check(p,'ZONE-A',81)
for _ in range(60):
    m=c.poll(1)
    if m and not m.error() and json.loads(m.value())['original_event'].get('event_id')==bad['event_id']: break
else: raise AssertionError('DLQ message missing')
c.close(); print('PASS: DLQ and subsequent valid event')
p='SKU-V1-'+suffix; p2='SKU-V2-'+suffix
assert submit(event('PRODUCT_RECEIVED',p,q=10),1).supplier_id is None
assert submit(event('PRODUCT_RECEIVED',p2,q=20,supplier_id='SUP-001'),2).supplier_id=='SUP-001'
assert db.execute('SELECT * FROM inventory_by_product_zone WHERE product_id=%s AND zone_id=%s',(p2,'ZONE-A')).one().supplier_id=='SUP-001'
print('PASS: schema V1 and V2')
print('ALL automated scenarios passed')
