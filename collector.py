"""One VM process records all routes at application-receive entry."""
import asyncio,hashlib,json,os,resource,secrets,ssl,threading,time,uuid
from pathlib import Path
from aiohttp import web,ClientSession,WSMsgType
from common import records,digest

CONFIG=json.loads(Path('/home/bench/app/config.json').read_text())
TOKEN=CONFIG['token'];BOOT=uuid.uuid4().hex
CASES={};LOCK=threading.Lock();NOTIFIERS=set();LOOP=None;ERRORS=[]
READY={'eventhubs':False,'mqtt':False};PUB=None

def record(raw,arrival_ns):
    try:
        obj=json.loads(raw)
        for value in records(obj):
            run=value['run']
            with LOCK:
                if run not in CASES:continue
                row={'run':run,'seq':value['seq'],'vm_receive_ns':arrival_ns,'sha256':digest(value),'payload_bytes':len(json.dumps(value,separators=(',',':')).encode())}
                CASES[run].append(row)
            LOOP.call_soon_threadsafe(notify,row)
    except (ValueError,TypeError,KeyError):ERRORS.append('record_decode_failed')

def notify(row):
    for q in list(NOTIFIERS):
        try:q.put_nowait(row)
        except asyncio.QueueFull:ERRORS.append('notification_queue_full')

@web.middleware
async def auth(request,handler):
    if not secrets.compare_digest(request.headers.get('Authorization',''),'Bearer '+TOKEN):raise web.HTTPUnauthorized()
    return await handler(request)

async def clock(request):
    t2=time.perf_counter_ns();result={'t2':t2,'boot':BOOT,'t3':time.perf_counter_ns()}
    return web.json_response(result)

async def health(request):return web.json_response({'boot':BOOT,'ready':READY,'errors':ERRORS[-20:],'cases':len(CASES),'process_cpu_s':time.process_time(),'rss_kb':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'vm_clock':time.get_clock_info('perf_counter')._asdict() if hasattr(time.get_clock_info('perf_counter'),'_asdict') else str(time.get_clock_info('perf_counter'))})

async def ingest(request):
    raw=await request.read();now=time.perf_counter_ns();record(raw,now)
    return web.json_response({'accepted':True})

async def ingest_ws(request):
    ws=web.WebSocketResponse(compress=False,max_msg_size=100000);await ws.prepare(request)
    async for msg in ws:
        now=time.perf_counter_ns()
        if msg.type in (WSMsgType.TEXT,WSMsgType.BINARY):
            record(msg.data,now);await ws.send_json({'accepted':True})
    return ws

async def notifications(request):
    ws=web.WebSocketResponse(compress=False,heartbeat=20);await ws.prepare(request)
    queue=asyncio.Queue(maxsize=4096);NOTIFIERS.add(queue)
    async def outbound():
        while True:await ws.send_json(await queue.get())
    task=asyncio.create_task(outbound())
    try:
        async for _ in ws:pass
    finally:
        NOTIFIERS.discard(queue);task.cancel()
        await asyncio.gather(task,return_exceptions=True)
    return ws

async def pubsub_receive(ws):
    async for msg in ws:
        now=time.perf_counter_ns()
        if msg.type==WSMsgType.TEXT:
            obj=json.loads(msg.data)
            if obj.get('type')=='message':record(obj['data'],now)

async def new_case(request):
    global PUB
    value=await request.json();run=value['run']
    with LOCK:
        if run in CASES:raise web.HTTPConflict()
        CASES[run]=[]
    if PUB:
        await PUB[0].close();await asyncio.gather(PUB[1],return_exceptions=True);PUB=None
    if value['method'] in ('webpubsub','beam-websocket'):
        ws=await request.app['session'].ws_connect(CONFIG['pubsub_url'],protocols=['json.webpubsub.azure.v1'],compress=0,timeout=20)
        await ws.send_json({'type':'joinGroup','group':run,'ackId':1})
        while True:
            obj=await ws.receive_json()
            if obj.get('type')=='ack' and obj.get('ackId')==1:
                if not obj.get('success'):raise RuntimeError('pubsub_join_failed')
                break
        PUB=(ws,asyncio.create_task(pubsub_receive(ws)))
    return web.json_response({'ready':True,'boot':BOOT})

async def get_case(request):
    with LOCK:rows=list(CASES.get(request.match_info['run'],[]))
    return web.json_response({'rows':rows,'boot':BOOT,'errors':ERRORS[-20:]})

def eventhub_thread():
    from azure.eventhub import EventHubConsumerClient,TransportType
    try:
        c=EventHubConsumerClient.from_connection_string(CONFIG['eh_listen'],consumer_group='$Default',eventhub_name='bench',transport_type=TransportType.Amqp,logging_enable=False,retry_total=0)
        last=c.get_partition_properties('0')['last_enqueued_sequence_number']
        def batch(context,events):
            for event in events:
                now=time.perf_counter_ns();record(event.body_as_str(),now)
        c.receive_batch(batch,partition_id='0',starting_position=last,prefetch=1,max_batch_size=1,max_wait_time=.05,on_partition_initialize=lambda c:READY.update(eventhubs=True),on_error=lambda c,e:ERRORS.append('eh_'+type(e).__name__))
    except Exception as e:ERRORS.append('eh_thread_'+type(e).__name__)

def mqtt_start():
    import paho.mqtt.client as mqtt
    c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id='vm-common-subscriber',clean_session=True,protocol=mqtt.MQTTv311)
    c.username_pw_set('subscriber');c.tls_set(certfile='/home/bench/app/mqtt-cert.pem',keyfile='/home/bench/app/mqtt-key.pem')
    def connected(client,userdata,flags,reason,properties):
        if reason==0:client.subscribe('bench/#',qos=1)
        else:ERRORS.append('mqtt_connect_rejected')
    c.on_connect=connected;c.on_subscribe=lambda *args:READY.update(mqtt=True)
    c.on_message=lambda client,userdata,msg:record(msg.payload,time.perf_counter_ns())
    c.connect(CONFIG['mqtt_host'],8883,keepalive=30);c.loop_start();return c

async def start(app):
    global LOOP
    LOOP=asyncio.get_running_loop();app['session']=ClientSession()
    threading.Thread(target=eventhub_thread,daemon=True).start();app['mqtt']=mqtt_start()

async def stop(app):
    await app['session'].close();app['mqtt'].disconnect();app['mqtt'].loop_stop()

app=web.Application(middlewares=[auth],client_max_size=100000)
for path,handler in [('/clock',clock),('/health',health),('/notify',notifications),('/ingest-ws',ingest_ws),('/case/{run}',get_case)]:app.router.add_get(path,handler)
app.router.add_post('/ingest',ingest);app.router.add_post('/case',new_case)
app.on_startup.append(start);app.on_cleanup.append(stop)
if __name__=='__main__':web.run_app(app,host='127.0.0.1',port=8080,access_log=None,print=None)
