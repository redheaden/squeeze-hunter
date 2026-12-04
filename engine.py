from dataclasses import dataclass, asdict
from collections import defaultdict
from statistics import median
import math

@dataclass(frozen=True)
class Market:
    venue: str
    symbol: str
    price: float
    units: float
    volume: float
    funding8: float | None
    ts: float

    @property
    def oi(self): return self.units * self.price


def pct(a, b): return 100 * (a / b - 1) if b > 0 else 0.0

def clamp(x): return max(0., min(1., x))


def clusters(history, current, direction, max_distance=8):
    """Scenario notional, NOT known liquidations. Model net new OI only."""
    bins = defaultdict(float)
    weights = [(5,.15),(10,.25),(20,.30),(50,.20),(100,.10)]
    for venue, rows in history.items():
        if venue not in current: continue
        cohorts = []
        for prev, cur in zip(rows, rows[1:]):
            if cur.ts-prev.ts > 100: # do not invent exposure over missing samples
                cohorts = []
                continue
            change = cur.units-prev.units
            if change < 0 and prev.units > 0:
                factor = max(0.,cur.units/prev.units)
                cohorts = [(p,q*factor) for p,q in cohorts]
            # Remove modeled levels already crossed by observed mark snapshots.
            cohorts = [(p,q) for p,q in cohorts if (p>cur.price if direction==1 else p<cur.price)]
            if change > 0:
                for lev,w in weights:
                    # Simplified isolated linear liquidation; MMR assumption 0.5%.
                    p = cur.price*(1+direction/lev)/(1+direction*.005)
                    if (p>cur.price if direction==1 else p<cur.price):
                        cohorts.append((p, change*w))
        for p,q in cohorts:
            d = direction*pct(p,current[venue].price)
            if 0 < d <= max_distance:
                # Relative distance bins avoid mixing venue price bases.
                key=round(d*4)/4
                bins[key] += q*current[venue].price
    return sorted(({'distance_pct':d,'scenario_usd':round(v)} for d,v in bins.items() if d>0),key=lambda x:x['distance_pct'])


def evaluate(symbol, current, history, flows, now, min_venues=2):
    # Same venues, same windows, OI in base units (not changing USD mark value).
    def match(seconds):
        out={}
        for v,m in current.items():
            rows=history.get(v,[])
            if not rows: continue
            old=min(rows,key=lambda r:abs(r.ts-(now-seconds)))
            if abs(old.ts-(now-seconds)) <= max(20,seconds*.08) and old.ts < m.ts:
                out[v]=old
        return out
    old15=match(900); old5=match(300); old1=match(60)
    venues=set(old15)&set(old5)&set(old1)
    if len(venues)<min_venues: return []
    curr={v:current[v] for v in venues}
    def oi_change(old):
        # Constant-price USD weights; unaffected by change in mark prices.
        return pct(sum(curr[v].units*old[v].price for v in venues),sum(old[v].oi for v in venues))
    def price_change(old): return median(pct(curr[v].price,old[v].price) for v in venues)
    oi15,oi5,oi1=map(oi_change,(old15,old5,old1))
    r15,r5,r1=map(price_change,(old15,old5,old1))
    notional=sum(x.oi for x in curr.values())
    fs=[x for x in curr.values() if x.funding8 is not None]
    funding=sum(x.oi*x.funding8 for x in fs)/sum(x.oi for x in fs) if fs else None
    funding_coverage=sum(x.oi for x in fs)/notional
    price=median(x.price for x in curr.values())
    # Compression relative to preceding hour, not a fixed volatility threshold.
    ranges=[]
    for v,m in curr.items():
        rows=history[v]; recent=[r.price for r in rows if r.ts>=now-900]; past=[r.price for r in rows if now-3600<=r.ts<now-900]
        if len(recent)>=5 and len(past)>=10:
            ranges.append((max(recent)-min(recent))/max(max(past)-min(past),m.price*.001))
    compression=clamp(1-median(ranges)) if ranges else 0
    result=[]
    for d in (1,-1):
        levels=clusters(history,curr,d); opposite=clusters(history,curr,-d)
        near=sum(x['scenario_usd'] for x in levels if x['distance_pct']<=3)
        other=sum(x['scenario_usd'] for x in opposite if x['distance_pct']<=3)
        flow=flows.get(d,{})
        cvd=flow.get('delta_ratio'); liq=flow.get('liquidations_usd',0)
        # Flow only on verified, continuously subscribed feeds; missing != zero.
        setup=round(25*clamp(oi15/5)+18*clamp(-d*(funding or 0)/.0006)*funding_coverage+12*compression+12*clamp((near-other)/max(notional*.025,1))+8*clamp(-d*r15/2)+10*clamp(near/max(notional*.03,1)))
        momentum=clamp(d*r1/.8)
        trigger=round(15*momentum+10*clamp(d*(cvd or 0)/.25)+10*clamp(-oi1/1.2)+10*clamp(liq/max(notional*.001,1)))
        stage='WATCH'
        if setup>=38: stage='SETUP'
        if d*r1>=.3 and (d*(cvd or 0)>.08 or liq>notional*.00015) and setup+trigger>=45: stage='TRIGGER'
        if d*r1>=.5 and oi1<-.25 and liq>notional*.0003: stage='CASCADE'
        result.append(dict(symbol=symbol,direction='SHORT_SQUEEZE' if d==1 else 'LONG_SQUEEZE',stage=stage,score=min(100,round((setup+trigger)/130*100)),setup_score=setup,trigger_score=trigger,price=price,oi_usd=notional,oi15_pct=oi15,oi5_pct=oi5,oi1_pct=oi1,price15_pct=r15,price5_pct=r5,price1_pct=r1,funding8_pct=funding*100 if funding is not None else None,funding_coverage=funding_coverage,venues=sorted(venues),flow_venues=flow.get('venues',[]),cvd_ratio=cvd,observed_liq_usd=liq,near_scenario_usd=near,opposite_scenario_usd=other,levels=levels,ts=now))
    return result
