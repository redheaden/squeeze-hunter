import asyncio, logging, time
from collections import defaultdict, deque
from sources import f
log=logging.getLogger('flows')

class Flow:
    def __init__(self):
        self.buckets=defaultdict(dict); self.online={}; self.tasks=[]
    def add(self,venue,symbol,ts,buy=0,sell=0,short=0,long=0):
        now=time.time()
        if not now-120<=ts<=now+5:return
        key=(venue,symbol); b=self.buckets[key]; sec=int(ts)
        row=b.setdefault(sec,[0.,0.,0.,0.]); row[0]+=buy;row[1]+=sell;row[2]+=short;row[3]+=long
        if len(b)>125:
            for t in list(b):
                if t<now-120:del b[t]
    def read(self,symbol,now):
        values=[0.,0.,0.,0.]; venues=[]
        for v in ('binance','bybit'):
            start=self.online.get((v,symbol))
            if start is None or now-start<60:continue
            venues.append(v)
            for t,r in self.buckets.get((v,symbol),{}).items():
                if now-60<=t<=now:
                    values=[x+y for x,y in zip(values,r)]
        buy,sell,short,long=values; ratio=(buy-sell)/(buy+sell) if buy+sell else None
        return {1:{'delta_ratio':ratio,'liquidations_usd':short,'venues':venues},-1:{'delta_ratio':ratio,'liquidations_usd':long,'venues':venues}}
    def start(self,session,groups):
        for venue,symbols in groups.items():
            for i in range(0,len(symbols),40):self.tasks.append(asyncio.create_task(self.connect(session,venue,symbols[i:i+40])))
    async def close(self):
        for t in self.tasks:t.cancel()
        await asyncio.gather(*self.tasks,return_exceptions=True)
    async def connect(self,s,venue,symbols):
        delay=2; keys=[(venue,x) for x in symbols]
        while True:
            try:
                if venue=='binance':
                    url='wss://fstream.binance.com/market/stream'; args=[x.lower()+suffix for x in symbols for suffix in ('@aggTrade','@forceOrder')]; sub={'method':'SUBSCRIBE','params':args,'id':1}
                else:
                    url='wss://stream.bybit.com/v5/public/linear';args=[prefix+x for x in symbols for prefix in ('publicTrade.','allLiquidation.')];sub={'op':'subscribe','args':args}
                async with s.ws_connect(url,heartbeat=15,receive_timeout=45,max_msg_size=8*1024*1024) as ws:
                    # Bybit subscribe payload split to avoid length limits.
                    if venue=='bybit':
                        for i in range(0,len(args),20):await ws.send_json({'op':'subscribe','args':args[i:i+20]})
                    else:await ws.send_json(sub)
                    expected=(len(args)+19)//20 if venue=='bybit' else 1; acks=0; next_ping=time.monotonic()+15; last_msg=time.monotonic()
                    while True:
                        if venue=='bybit' and time.monotonic()>=next_ping:
                            await ws.send_json({'op':'ping'});next_ping=time.monotonic()+15
                        try:msg=await ws.receive(timeout=5)
                        except asyncio.TimeoutError:
                            # Heartbeat manages transport; explicit idle timeout on lack of messages.
                            if not hasattr(ws,'closed') or ws.closed:break
                            if time.monotonic()-last_msg>45:raise RuntimeError('idle websocket')
                            continue
                        last_msg=time.monotonic()
                        if msg.type.name!='TEXT':
                            if msg.type.name in ('CLOSED','CLOSE','ERROR','CLOSING'):break
                            continue
                        obj=msg.json()
                        if venue=='binance' and 'id' in obj:
                            if obj.get('code') is not None or obj.get('result') is not None:raise RuntimeError('subscription rejected')
                            acks+=1
                        elif venue=='bybit' and obj.get('op')=='subscribe':
                            if not obj.get('success'):raise RuntimeError('subscription rejected')
                            acks+=1
                        if acks>=expected and keys[0] not in self.online:
                            for k in keys:self.online[k]=time.time()
                            delay=2
                        if venue=='binance':self.binance(obj.get('data',obj))
                        else:self.bybit(obj)
            except asyncio.CancelledError:raise
            except Exception as e:log.warning('%s WS reconnect: %s',venue,type(e).__name__)
            finally:
                for k in keys:self.online.pop(k,None)
            await asyncio.sleep(delay);delay=min(delay*2,60)
    def binance(self,x):
        if x.get('e')=='aggTrade':
            value=f(x['p'])*f(x['q']);self.add('binance',x['s'],f(x['T'])/1000,buy=value if not x['m'] else 0,sell=value if x['m'] else 0)
        elif x.get('e')=='forceOrder':
            o=x['o'];value=(f(o.get('ap')) or f(o['p']))*f(o.get('l'))
            self.add('binance',o['s'],f(o['T'])/1000,short=value if o['S']=='BUY' else 0,long=value if o['S']=='SELL' else 0)
    def bybit(self,x):
        topic=x.get('topic','')
        if not topic.startswith(('publicTrade.','allLiquidation.')):return
        for r in x['data']:
            value=f(r['v'])*f(r['p']); ts=f(r['T'])/1000
            if topic.startswith('publicTrade.'):
                if r.get('BT') or r.get('RPI'):continue
                self.add('bybit',r['s'],ts,buy=value if r['S']=='Buy' else 0,sell=value if r['S']=='Sell' else 0)
            else:
                # Bybit S is POSITION side, opposite of Binance forced order side.
                self.add('bybit',r['s'],ts,short=value if r['S']=='Sell' else 0,long=value if r['S']=='Buy' else 0)
