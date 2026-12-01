"""Container Apps forwards each original message to the common VM collector."""
import asyncio,os,secrets,ssl
from aiohttp import web,ClientSession,TCPConnector,WSMsgType
CTX=ssl.create_default_context(cadata=os.environ['VM_CA'])
TOKEN=os.environ['BENCH_TOKEN'];VM=os.environ['VM_URL']
HEAD={'Authorization':'Bearer '+TOKEN}
@web.middleware
async def auth(request,handler):
    if not secrets.compare_digest(request.headers.get('Authorization',''),'Bearer '+TOKEN):raise web.HTTPUnauthorized()
    return await handler(request)
async def http(request):
    raw=await request.read()
    async with request.app['session'].post(VM+'/ingest',data=raw) as response:
        body=await response.read();return web.Response(status=response.status,body=body,content_type='application/json')
async def websocket(request):
    client=web.WebSocketResponse(compress=False,max_msg_size=100000);await client.prepare(request)
    async with request.app['session'].ws_connect(VM.replace('https:','wss:')+'/ingest-ws',compress=0,max_msg_size=100000) as upstream:
        async def forward(a,b):
            async for m in a:
                if m.type==WSMsgType.BINARY:await b.send_bytes(m.data)
                elif m.type==WSMsgType.TEXT:await b.send_str(m.data)
        tasks=[asyncio.create_task(forward(client,upstream)),asyncio.create_task(forward(upstream,client))]
        done,pending=await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
        for t in pending:t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
    return client
async def start(app):app['session']=ClientSession(connector=TCPConnector(ssl=CTX,limit=32),headers=HEAD)
async def stop(app):await app['session'].close()
app=web.Application(middlewares=[auth],client_max_size=100000)
app.router.add_post('/ingest',http);app.router.add_get('/ingest-ws',websocket)
app.on_startup.append(start);app.on_cleanup.append(stop)
web.run_app(app,host='0.0.0.0',port=8080,access_log=None,print=None)
