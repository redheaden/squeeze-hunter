import asyncio, logging, time, math
from engine import Market
log=logging.getLogger('sources')
B='https://fapi.binance.com'; Y='https://api.bybit.com'; O='https://www.okx.com'; H='https://api.hyperliquid.xyz'

def f(x):
    try:
        n=float(x); return n if math.isfinite(n) else 0.
    except (ValueError,TypeError): return 0.

async def req(session,url,params=None,body=None,headers=None):
    async with session.request('POST' if body is not None else 'GET',url,params=params,json=body,headers=headers) as r:
        r.raise_for_status(); obj=await r.json(content_type=None)
        if isinstance(obj,dict) and (('retCode' in obj and obj['retCode']!=0) or ('code' in obj and str(obj['code'])!='0')):
            raise RuntimeError(f'API error {obj.get("code",obj.get("retCode"))}')
        return obj

class Sources:
    def __init__(self,s): self.s=s; self.meta={}; self.meta_at=0
    async def binance_meta(self):
        info,adj=await asyncio.gather(req(self.s,B+'/fapi/v1/exchangeInfo'),req(self.s,B+'/fapi/v1/fundingInfo'))
        hours={x['symbol']:f(x['fundingIntervalHours']) for x in adj}
        return {x['symbol']:hours.get(x['symbol'],8) for x in info['symbols'] if x['status']=='TRADING' and x['contractType']=='PERPETUAL' and x['quoteAsset']=='USDT'}
    async def bybit_meta(self):
        out={}; cursor=''
        while True:
            p={'category':'linear','limit':1000,'status':'Trading'}
            if cursor:p['cursor']=cursor
            data=(await req(self.s,Y+'/v5/market/instruments-info',p))['result']
            for x in data['list']:
                if x['contractType']=='LinearPerpetual' and x['quoteCoin']=='USDT':out[x['symbol']]=f(x['fundingInterval'])/60
            new=data.get('nextPageCursor','')
            if not new or new==cursor:break
            cursor=new
        return out
    async def refresh(self):
        if time.time()-self.meta_at<1800 and self.meta:return
        results=await asyncio.gather(self.binance_meta(),self.bybit_meta(),return_exceptions=True)
        for k,res in zip(('binance','bybit'),results):
            if isinstance(res,Exception):log.warning('%s metadata unavailable: %s',k,type(res).__name__)
            else:self.meta[k]=res
        self.meta_at=time.time() if len(self.meta)==2 else time.time()-1740
    async def binance(self,limit,watch):
        meta=self.meta.get('binance',{})
        if not meta:return []
        tick,mark=await asyncio.gather(req(self.s,B+'/fapi/v1/ticker/24hr'),req(self.s,B+'/fapi/v1/premiumIndex'))
        marks={x['symbol']:x for x in mark}; tick=[x for x in tick if x['symbol'] in meta and x['symbol'] in marks]
        tick.sort(key=lambda x:(x['symbol'] in watch,f(x['quoteVolume'])),reverse=True)
        sem=asyncio.Semaphore(8)
        async def one(x):
            sym=x['symbol']; m=marks[sym]
            async with sem:
                try:
                    o=await req(self.s,B+'/fapi/v1/openInterest',{'symbol':sym}); p=f(m['markPrice']); u=f(o['openInterest']); hours=meta[sym]
                    return Market('binance',sym,p,u,f(x['quoteVolume']),f(m['lastFundingRate'])*8/hours if hours else None,time.time()) if p>0 and u>0 else None
                except Exception as e:log.debug('Binance %s OI: %s',sym,type(e).__name__);return None
                finally:await asyncio.sleep(.12)
        return [x for x in await asyncio.gather(*(one(x) for x in tick[:limit])) if x]
    async def bybit(self):
        meta=self.meta.get('bybit',{}); now=time.time(); out=[]
        if not meta:return out
        data=(await req(self.s,Y+'/v5/market/tickers',{'category':'linear'}))['result']['list']
        for x in data:
            sym=x['symbol']; p=f(x['markPrice']); u=f(x['openInterest']); h=f(x.get('fundingIntervalHour')) or meta.get(sym,0)
            if sym in meta and p>0 and u>0:out.append(Market('bybit',sym,p,u,f(x['turnover24h']),f(x.get('fundingRate'))*8/h if h and x.get('fundingRate') not in ('',None) else None,now))
        return out
    async def okx(self):
        oi,marks,ticks=await asyncio.gather(req(self.s,O+'/api/v5/public/open-interest',{'instType':'SWAP'}),req(self.s,O+'/api/v5/public/mark-price',{'instType':'SWAP'}),req(self.s,O+'/api/v5/market/tickers',{'instType':'SWAP'}))
        mp={x['instId']:f(x['markPx']) for x in marks['data']}; tv={x['instId']:f(x['volCcy24h']) for x in ticks['data']}; out=[]; now=time.time()
        for x in oi['data']:
            k=x['instId']; p=mp.get(k,0); u=f(x.get('oiCcy'))
            if k.endswith('-USDT-SWAP') and p>0 and u>0:out.append(Market('okx',k.split('-')[0]+'USDT',p,u,tv.get(k,0)*p,None,now))
        return out
    async def hyperliquid(self):
        meta,ctx=await req(self.s,H+'/info',body={'type':'metaAndAssetCtxs'}); out=[]; now=time.time()
        for m,x in zip(meta['universe'],ctx):
            name=m['name'];p=f(x['markPx']);u=f(x['openInterest'])
            if name.isascii() and name.isalnum() and name.upper()==name and not m.get('isDelisted') and p>0 and u>0:out.append(Market('hyperliquid',name+'USDT',p,u,f(x['dayNtlVlm']),f(x['funding'])*8,now))
        return out
    async def collect(self,limit,watch):
        await self.refresh()
        result=await asyncio.gather(self.binance(limit,watch),self.bybit(),self.okx(),self.hyperliquid(),return_exceptions=True)
        out=[]
        for name,r in zip(('binance','bybit','okx','hyperliquid'),result):
            if isinstance(r,Exception):log.warning('%s collection failed: %s',name,type(r).__name__)
            else:out.extend(r);log.info('%s: %s markets',name,len(r))
        return out

async def coinglass_map(session,key,symbol):
    obj=await req(session,'https://open-api-v4.coinglass.com/api/futures/liquidation/aggregated-map',{'symbol':symbol.removesuffix('USDT'),'range':'1d'},headers={'CG-API-KEY':key})
    markets=[]
    for m in obj['data']['data']:
        inst=m.get('instrument',{}); points=[]
        for price,entries in m.get('liqMapV2',{}).items():
            # Maximum intensity within a price bin; no currency unit or aggregation across venues.
            values=[f(e[1]) for e in entries if len(e)>1]
            if values and f(price)>0:points.append({'price':f(price),'intensity':max(values)})
        markets.append({'exchange':inst.get('exName'),'instrument':inst.get('instrumentId'),'levels':sorted(points,key=lambda p:p['intensity'],reverse=True)[:20]})
    return {'last_price':f(obj['data'].get('last_price')),'markets':markets,'ts':time.time()}
