"""Payload reconciliation and explicit cross-host timing bounds."""
import hashlib,json,math,statistics
FIELDS=('run','seq','created_at_utc','data')
METHODS=['eventhubs-amqp','eventhubs-wss','eventhubs-https','beam-http','funnel-http',
         'mqtt-tls','mqtt-wss','beam-mqtt','webpubsub','beam-websocket',
         'container-https','container-wss','vm-https','vm-wss']

def records(value):
    if isinstance(value,dict):
        if all(k in value for k in FIELDS):yield {k:value[k] for k in FIELDS}
        else:
            for child in value.values():yield from records(child)
    elif isinstance(value,list):
        for child in value:yield from records(child)
    elif isinstance(value,str) and value.lstrip().startswith(('{','[')):
        try:yield from records(json.loads(value))
        except ValueError:pass

def encode(value):return json.dumps(value,separators=(',',':'),ensure_ascii=True).encode()
def digest(value):return hashlib.sha256(encode(value)).hexdigest()
def distribution(values):
    if not values:return None
    a=sorted(values);n=len(a)
    return {'n':n,'median':statistics.median(a),'p95':a[math.ceil(n*.95)-1],
            'p99':a[math.ceil(n*.99)-1],'max':a[-1],'min':a[0]}

def calibration(samples):
    best=min(samples,key=lambda s:(s['t4']-s['t1'])-(s['t3']-s['t2']))
    low=best['t3']-best['t4'];high=best['t2']-best['t1']
    return {'offset_ns':(low+high)/2,'low_ns':low,'high_ns':high,
            'at_source_ns':(best['t1']+best['t4'])/2,'halfwidth_ms':(high-low)/2e6,'samples':samples}

def offset_at(pre,post,source_ns):
    span=post['at_source_ns']-pre['at_source_ns']
    w=max(0,min(1,(source_ns-pre['at_source_ns'])/span)) if span else 0
    # Linear interpolation assumes no clock step and smooth drift; retain bounds.
    return {k:pre[k]*(1-w)+post[k]*w for k in ('offset_ns','low_ns','high_ns')}
