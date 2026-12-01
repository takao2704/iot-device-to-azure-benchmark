"""Identical Linux sender runtime for all fourteen paths. No Azure control-plane calls."""
import argparse,asyncio,concurrent.futures,datetime as dt,json,logging,os,random,ssl,time,uuid
from pathlib import Path
import aiohttp
from common import METHODS,encode,digest,calibration,offset_at,distribution
logging.getLogger('azure').setLevel(logging.ERROR)
CFG=json.loads(Path('/run/bench/config.json').read_text())
VM=CFG['vm_url'];HEAD={'Authorization':'Bearer '+CFG['token']}
CTX=ssl.create_default_context();CTX.load_verify_locations(cafile='/run/bench/vm-ca.pem')
OUT=Path('/out');NOTICES={};ALL_ERRORS=[]

async def clock(session):
    samples=[]
    for _ in range(24):
        t1=time.perf_counter_ns()
        async with session.get(VM+'/clock') as response:
            b=await response.read();t4=time.perf_counter_ns();obj=json.loads(b)
        samples.append({'t1':t1,'t2':obj['t2'],'t3':obj['t3'],'t4':t4,'boot':obj['boot']})
        await asyncio.sleep(.005)
    if len({s['boot'] for s in samples})!=1:raise RuntimeError('collector_restarted')
    return calibration(samples)

async def notice_loop(ws):
    async for msg in ws:
        now=time.perf_counter_ns()
        if msg.type==aiohttp.WSMsgType.TEXT:
            row=json.loads(msg.data);NOTICES.setdefault((row['run'],row['seq']),now)

class Adapter:
    def __init__(self,method,run,session,ledger):
        self.method,self.run,self.session,self.ledger=method,run,session,ledger
        self.pending={};self.tasks=[];self.sock=None;self.eh=None;self.mqtt=None;self.lock=asyncio.Lock();self.errors=[]

    async def open(self):
        m=self.method
        if m in ('eventhubs-amqp','eventhubs-wss'):
            from azure.eventhub import EventHubProducerClient
            from azure.eventhub import TransportType
            def success(events,partition):
                now=time.perf_counter_ns()
                for event in events:
                    value=json.loads(event.body_as_str())
                    if value['seq'] in self.ledger:self.ledger[value['seq']]['ack_ns']=now
            def error(events,partition,exc):self.errors.append('eh_publish_'+type(exc).__name__)
            self.eh=EventHubProducerClient.from_connection_string(CFG['eh_send'],eventhub_name='bench',transport_type=TransportType.AmqpOverWebsocket if m.endswith('wss') else TransportType.Amqp,retry_total=0,logging_enable=False,buffered_mode=True,max_wait_time=.01,max_buffer_length=64,on_success=success,on_error=error)
            self.eh_pool=concurrent.futures.ThreadPoolExecutor(max_workers=1)
            await asyncio.get_running_loop().run_in_executor(self.eh_pool,self.eh.get_eventhub_properties)
        elif m in ('mqtt-tls','mqtt-wss','beam-mqtt'):
            import paho.mqtt.client as mqtt
            loop=asyncio.get_running_loop();ready=loop.create_future();self.closed=loop.create_future()
            auth='beam-publisher' if m=='beam-mqtt' else ('wss-publisher' if m=='mqtt-wss' else 'publisher')
            c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id='linux-'+auth,clean_session=True,protocol=mqtt.MQTTv311,transport='websockets' if m=='mqtt-wss' else 'tcp',reconnect_on_failure=False)
            c.username_pw_set(auth);c.max_inflight_messages_set(32);c.max_queued_messages_set(64)
            if m!='beam-mqtt':c.tls_set(certfile='/run/bench/mqtt-cert.pem',keyfile='/run/bench/mqtt-key.pem')
            if m=='mqtt-wss':c.ws_set_options(path='/mqtt')
            def connected(c,u,f,r,p):
                def finish():
                    if not ready.done():ready.set_result(not r.is_failure)
                loop.call_soon_threadsafe(finish)
            def published(c,u,mid,r,p):
                stamp=time.perf_counter_ns()
                def ack():
                    if mid in self.pending:self.ledger[self.pending.pop(mid)]['ack_ns']=stamp
                    else:self.pending[mid]=('early',stamp)
                loop.call_soon_threadsafe(ack)
            def disconnected(c,u,f,r,p):
                if r.is_failure:self.errors.append('mqtt_disconnect_'+str(r.value))
                loop.call_soon_threadsafe(lambda:self.closed.set_result(True) if not self.closed.done() else None)
            c.on_connect=connected;c.on_publish=published;c.on_disconnect=disconnected
            await asyncio.to_thread(c.connect,'beam.soracom.io' if m=='beam-mqtt' else CFG['mqtt_host'],1883 if m=='beam-mqtt' else (443 if m=='mqtt-wss' else 8883),30)
            c.loop_start();self.mqtt=c
            if not await asyncio.wait_for(ready,20):raise RuntimeError('mqtt_connect_rejected')
        elif m in ('webpubsub','beam-websocket'):
            url=CFG['pubsub_url']
            if m=='beam-websocket':url='ws://beam.soracom.io:18080'+url.split(CFG['pubsub_host'],1)[1]
            self.sock=await self.session.ws_connect(url,protocols=['json.webpubsub.azure.v1'],compress=0,max_msg_size=100000,headers={'Authorization':''})
            async def acks():
                async for msg in self.sock:
                    now=time.perf_counter_ns()
                    if msg.type==aiohttp.WSMsgType.TEXT:
                        row=json.loads(msg.data)
                        if row.get('type')=='ack':
                            seq=row['ackId']-1000
                            if not row.get('success'):self.errors.append('pubsub_ack_rejected')
                            elif seq in self.ledger:self.ledger[seq]['ack_ns']=now
            self.tasks.append(asyncio.create_task(acks()))
        elif m in ('vm-wss','container-wss'):
            base=VM if m=='vm-wss' else 'https://'+CFG['ca_host']
            self.sock=await self.session.ws_connect(base.replace('https:','wss:')+'/ingest-ws',compress=0,max_msg_size=100000)
            async def drain():
                async for _ in self.sock:pass
            self.tasks.append(asyncio.create_task(drain()))

    async def send(self,raw,seq):
        m=self.method
        try:
            if self.eh:
                from azure.eventhub import EventData
                await asyncio.get_running_loop().run_in_executor(self.eh_pool,lambda:self.eh.send_event(EventData(raw),partition_id='0',timeout=10))
            elif self.mqtt:
                info=self.mqtt.publish('bench/'+self.run,raw,qos=1)
                if info.rc!=0:raise RuntimeError('mqtt_publish_queue_rejected')
                old=self.pending.get(info.mid)
                if isinstance(old,tuple):self.ledger[seq]['ack_ns']=old[1];self.pending.pop(info.mid)
                else:self.pending[info.mid]=seq
            elif self.sock:
                if m in ('webpubsub','beam-websocket'):
                    await self.sock.send_json({'type':'sendToGroup','group':self.run,'dataType':'text','data':raw.decode(),'noEcho':True,'ackId':seq+1000})
                else:await self.sock.send_bytes(raw)
            else:
                if m=='eventhubs-https':url=CFG['eh_url'];headers={'Authorization':CFG['eh_sas'],'x-ms-retrypolicy':'NoRetry'}
                elif m=='beam-http':url='http://beam.soracom.io:8888/';headers={'Authorization':''}
                elif m=='funnel-http':url='http://funnel.soracom.io/';headers={'Authorization':''}
                else:url=(VM if m=='vm-https' else 'https://'+CFG['ca_host'])+'/ingest';headers={}
                async with self.session.post(url,data=raw,headers={'Content-Type':'application/json',**headers}) as response:
                    await response.read();self.ledger[seq]['ack_ns']=time.perf_counter_ns();self.ledger[seq]['http_status']=response.status
                    if response.status<200 or response.status>=300:raise RuntimeError('http_status_'+str(response.status))
        except Exception as e:self.errors.append('send_'+m+'_'+type(e).__name__)

    async def close(self):
        if self.eh:
            await asyncio.get_running_loop().run_in_executor(self.eh_pool,self.eh.close)
            self.eh_pool.shutdown(wait=True)
        if self.mqtt:
            for _ in range(100):
                if not self.pending:break
                await asyncio.sleep(.05)
            self.mqtt.disconnect()
            try:await asyncio.wait_for(self.closed,5)
            except asyncio.TimeoutError:self.errors.append('mqtt_disconnect_timeout')
            await asyncio.to_thread(self.mqtt.loop_stop)
        if self.sock:await self.sock.close()
        for task in self.tasks:task.cancel()
        await asyncio.gather(*self.tasks,return_exceptions=True)

    async def drain(self):
        if self.eh:await asyncio.get_running_loop().run_in_executor(self.eh_pool,lambda:self.eh.flush(timeout=20))

def payload(run,seq,size):
    obj={'run':run,'seq':seq,'created_at_utc':dt.datetime.now(dt.timezone.utc).isoformat(),'data':''}
    obj['data']='x'*(size-len(encode(obj)));raw=encode(obj)
    if len(raw)!=size:raise RuntimeError('payload_size_mismatch')
    return obj,raw

async def run_case(method,round_index,count,session,smoke=False):
    run='vmbench-'+CFG['experiment']+'-'+uuid.uuid4().hex[:12]
    ledger={};warm=20
    async with session.post(VM+'/case',json={'run':run,'method':method}) as response:
        if response.status!=200:raise RuntimeError('case_start_failed')
        boot=(await response.json())['boot']
    adapter=Adapter(method,run,session,ledger);await adapter.open()
    jobs=set()
    async def submit(seq,size):
        obj,raw=payload(run,seq,size)
        ledger[seq]={'seq':seq,'size':size,'sha256':digest(obj),'source_start_ns':time.perf_counter_ns()}
        task=asyncio.create_task(adapter.send(raw,seq));jobs.add(task);task.add_done_callback(jobs.discard)
        if len(jobs)>256:raise RuntimeError('bounded_pending_limit_exceeded')
    try:
        start=asyncio.get_running_loop().time()+.05
        for i in range(warm):
            await asyncio.sleep(max(0,start+i*.1-asyncio.get_running_loop().time()));await submit(-i-1,20000)
        if jobs:await asyncio.gather(*jobs)
        await adapter.drain()
        for _ in range(150):
            if all((run,-i-1) in NOTICES for i in range(warm)):break
            await asyncio.sleep(.1)
        else:raise RuntimeError('warmup_not_fully_received')
        pre=await clock(session)
        sizes=[15000,20000] if round_index%2==0 else [20000,15000]
        start=asyncio.get_running_loop().time()+.05
        for i in range(2*count):
            await asyncio.sleep(max(0,start+i*.1-asyncio.get_running_loop().time()));await submit(i,sizes[i//count])
        if jobs:await asyncio.wait_for(asyncio.gather(*jobs),30)
        await adapter.drain()
        for _ in range(200):
            if all((run,i) in NOTICES for i in range(2*count)):break
            await asyncio.sleep(.1)
        post=await clock(session)
        async with session.get(VM+'/case/'+run) as response:data=await response.json()
        async with session.get(VM+'/health') as response:health=await response.json()
        if boot!=data['boot'] or any(s['boot']!=boot for s in pre['samples']+post['samples']):raise RuntimeError('collector_restarted')
        rows=[r for r in data['rows'] if r['seq']>=0];byseq={};duplicates=0
        for r in rows:
            if r['seq'] in byseq:duplicates+=1
            else:byseq[r['seq']]=r
        result=[]
        for seq in range(2*count):
            sent=ledger[seq];row=dict(sent);received=byseq.get(seq)
            if received:
                row.update(received);offset=offset_at(pre,post,sent['source_start_ns']);delta=received['vm_receive_ns']-sent['source_start_ns']
                row.update({'estimated_ms':(delta-offset['offset_ns'])/1e6,'lower_ms':(delta-offset['high_ns'])/1e6,'upper_ms':(delta-offset['low_ns'])/1e6,'hash_match':sent['sha256']==received['sha256']})
            if (run,seq) in NOTICES:row['receipt_rtt_ms']=(NOTICES[(run,seq)]-sent['source_start_ns'])/1e6
            if 'ack_ns' in sent:row['ack_ms']=(sent['ack_ns']-sent['source_start_ns'])/1e6
            result.append(row)
        value={'method':method,'round':round_index,'run':run,'count_per_size':count,'interval_s':.1,'boot':boot,'calibration_pre':pre,'calibration_post':post,'clock_offset_drift_ms':(post['offset_ns']-pre['offset_ns'])/1e6,'rows':result,'vm_receipts':rows,'duplicates':duplicates,'errors':adapter.errors,'collector_health':health}
        folder=OUT/('smoke' if smoke else 'full');folder.mkdir(parents=True,exist_ok=True)
        path=folder/(f'{round_index:02d}-'+method+'.json');path.write_text(json.dumps(value,indent=2))
        missing=sum('vm_receive_ns' not in r for r in result)
        print(json.dumps({'method':method,'round':round_index,'sent':2*count,'received':2*count-missing,'duplicates':duplicates,'errors':adapter.errors,'p95_ms':distribution([r['estimated_ms'] for r in result if 'estimated_ms' in r])['p95'] if len(result)>missing else None,'clock_halfwidth_ms':max(pre['halfwidth_ms'],post['halfwidth_ms'])}),flush=True)
        if missing or duplicates or adapter.errors or any(not r.get('hash_match',False) for r in result):raise RuntimeError('case_integrity_failed')
    except Exception as exc:
        try:
            async with session.get(VM+'/case/'+run) as response:received=await response.json()
            folder=OUT/'diagnostics';folder.mkdir(parents=True,exist_ok=True)
            (folder/(run+'.json')).write_text(json.dumps({'method':method,'run':run,'error_type':type(exc).__name__,'source_errors':adapter.errors,'sent':ledger,'receiver':received},indent=2))
        except Exception:pass
        raise
    finally:await adapter.close()

async def main(args):
    connector=aiohttp.TCPConnector(limit=128,limit_per_host=64,ssl=CTX,keepalive_timeout=120)
    async with aiohttp.ClientSession(connector=connector,headers=HEAD,timeout=aiohttp.ClientTimeout(total=30)) as session:
        async with session.get(VM+'/health') as response:health=await response.json()
        if not all(health['ready'].values()):raise RuntimeError('collector_brokers_not_ready')
        async with session.ws_connect(VM.replace('https:','wss:')+'/notify',compress=0,heartbeat=20) as ws:
            task=asyncio.create_task(notice_loop(ws))
            try:
                for rnd in range(args.round_start,args.round_start+args.rounds):
                    order=list(args.methods or METHODS);random.Random(20261125+rnd).shuffle(order)
                    for method in order:await run_case(method,rnd,args.count,session,args.smoke)
            finally:task.cancel();await asyncio.gather(task,return_exceptions=True)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--smoke',action='store_true');p.add_argument('--count',type=int,default=100);p.add_argument('--rounds',type=int,default=3);p.add_argument('--round-start',type=int,default=0);p.add_argument('--methods',nargs='+',choices=METHODS);args=p.parse_args()
    try:asyncio.run(main(args))
    except Exception as e:print(json.dumps({'failed':True,'error_type':type(e).__name__,'code':str(e) if str(e).replace('_','').isalnum() else 'details_suppressed'}),flush=True);raise SystemExit(1)
