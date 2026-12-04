import asyncio, argparse, json, logging, os, sqlite3, time, html
from collections import defaultdict, deque
from dataclasses import asdict
from pathlib import Path
from statistics import median
import aiohttp
from engine import Market,evaluate
from sources import Sources, req, coinglass_map
from flows import Flow

logging.basicConfig(level=os.getenv('LOG_LEVEL','INFO'),format='%(asctime)s %(levelname)s %(name)s: %(message)s')
log=logging.getLogger('bot')
DATA=Path(os.getenv('DATA_DIR','data')); DATA.mkdir(parents=True,exist_ok=True)
WEB=DATA/'web';WEB.mkdir(exist_ok=True)
INTERVAL=max(15,int(os.getenv('POLL_SECONDS','30')))
LIMIT=max(1,min(500,int(os.getenv('MAX_MARKETS','100'))))
MIN_VOLUME=float(os.getenv('MIN_VOLUME_USD','2000000'))
MIN_VENUES=max(2,int(os.getenv('MIN_VENUES','2')))
WATCH={x.strip().upper() for x in os.getenv('WATCH_SYMBOLS','RIVERUSDT,EVAAUSDT,TRUMPUSDT,BTCUSDT').split(',') if x.strip()}
TOKEN=os.getenv('TELEGRAM_BOT_TOKEN',''); CHAT=os.getenv('TELEGRAM_CHAT_ID',''); CG=os.getenv('COINGLASS_API_KEY',''); CA=os.getenv('COINALYZE_API_KEY','')
HOURS=2; HISTORY=HOURS*3600

def database():
    db=sqlite3.connect(DATA/'market.sqlite3');db.execute('PRAGMA journal_mode=WAL');db.executescript('''CREATE TABLE IF NOT EXISTS snapshots(ts REAL,venue TEXT,symbol TEXT,price REAL,units REAL,volume REAL,funding8 REAL,PRIMARY KEY(ts,venue,symbol)); CREATE INDEX IF NOT EXISTS snap_ts ON snapshots(ts); CREATE INDEX IF NOT EXISTS snap_symbol_ts ON snapshots(symbol,ts); CREATE TABLE IF NOT EXISTS signals(id INTEGER PRIMARY KEY,ts REAL,symbol TEXT,direction TEXT,stage TEXT,price REAL,payload TEXT); CREATE TABLE IF NOT EXISTS outcomes(signal_id INTEGER,horizon INTEGER,ts REAL,return_pct REAL,mfe_pct REAL,mae_pct REAL,PRIMARY KEY(signal_id,horizon));''');return db

def insert(db,markets):
    db.executemany('INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?,?,?)',[(m.ts,m.venue,m.symbol,m.price,m.units,m.volume,m.funding8) for m in markets]);db.commit()

def load(db,now):
    h=defaultdict(lambda:defaultdict(deque))
    for ts,v,s,p,u,vol,fu in db.execute('SELECT * FROM snapshots WHERE ts>=? ORDER BY ts',(now-HISTORY,)):
        h[s][v].append(Market(v,s,p,u,vol,fu,ts))
    return h

async def notify(session,row):
    title='SHORT SQUEEZE ↑' if row['direction']=='SHORT_SQUEEZE' else 'LONG SQUEEZE ↓'
    fmt=lambda x:f'{x:+.3f}%' if x is not None else 'n/a'
    lv=sorted(row['levels'],key=lambda x:x['scenario_usd'],reverse=True)[:3]
    levels=', '.join(f"{x['distance_pct']:.2f}% (~${x['scenario_usd']:,.0f})" for x in lv) or 'нет данных'
    text=(f"{title} | {row['symbol']}\n{row['stage']} | Score {row['score']}/100 (не вероятность)\nЦена: {row['price']:.8g}\nOI (15m): {fmt(row['oi15_pct'])} | 1m: {fmt(row['oi1_pct'])}\nЦена 1m: {fmt(row['price1_pct'])}\nFunding/8h: {fmt(row['funding8_pct'])}\nЛиквидации 60s (набл.): ${row['observed_liq_usd']:,.0f}\nМодельные уровни: {levels}\nБиржи OI: {', '.join(row['venues'])}\nБиржи flow: {', '.join(row['flow_venues']) or 'нет'}\nНе торговая команда.")
    log.info('%s',text.replace('\n',' | '))
    if TOKEN and CHAT:
        try:
            async with session.post(f'https://api.telegram.org/bot{TOKEN}/sendMessage',json={'chat_id':CHAT,'text':text,'disable_web_page_preview':True}) as r:
                if r.status!=200:log.warning('Telegram HTTP %s',r.status)
        except Exception as e:log.warning('Telegram failed: %s',type(e).__name__)

def outcomes(db,now):
    # Record only horizons with a sufficiently close snapshot from each original venue.
    for sid,ts,sym,direction,price,payload in db.execute('SELECT id,ts,symbol,direction,price,payload FROM signals WHERE ts BETWEEN ? AND ?',(now-7200,now-60)).fetchall():
        done={x[0] for x in db.execute('SELECT horizon FROM outcomes WHERE signal_id=?',(sid,))};vs=json.loads(payload)['venues'];sgn=1 if direction=='SHORT_SQUEEZE' else -1
        for h in (60,180,300,900,1800,3600):
            if h in done or now<ts+h:continue
            rows=db.execute('SELECT ts,venue,price FROM snapshots WHERE symbol=? AND ts BETWEEN ? AND ? ORDER BY ts',(sym,ts,ts+h+INTERVAL)).fetchall()
            grouped=defaultdict(list)
            for t,v,p in rows:
                if v in vs:grouped[round((t-ts)/INTERVAL)].append((t,v,p))
            returns=[]
            for group in grouped.values():
                byv={v:(t,p) for t,v,p in group}
                if not all(v in byv for v in vs):continue
                t=median(z[0] for z in byv.values());p=median(z[1] for z in byv.values());returns.append((t,sgn*(p/price-1)*100))
            if not returns:continue
            end=min(returns,key=lambda r:abs(r[0]-(ts+h)))
            if abs(end[0]-(ts+h))>INTERVAL:continue
            valid=[r for t,r in returns if t<=end[0]]
            if valid:db.execute('INSERT OR IGNORE INTO outcomes VALUES(?,?,?,?,?,?)',(sid,h,end[0],end[1],max(0,max(valid)),min(0,min(valid))))
    db.commit()

async def coinalyze_check(s, rows):
    # Independent aggregator cross-check, not added to primary OI. Bound to 20 market calls per >=120s.
    if not CA:return {}
    headers={'api_key':CA}; metas=await req(s,'https://api.coinalyze.net/v1/future-markets',headers=headers)
    wanted={r['symbol'] for r in rows[:5]}; markets=[m for m in metas if m.get('is_perpetual') and m.get('quote_asset')=='USDT' and m.get('base_asset','')+'USDT' in wanted][:20]
    if not markets:return {}
    data=await req(s,'https://api.coinalyze.net/v1/open-interest',{'symbols':','.join(m['symbol'] for m in markets),'convert_to_usd':'true'},headers=headers)
    byid={m['symbol']:m for m in markets}; out=defaultdict(list)
    for x in data:
        m=byid.get(x['symbol']);
        if m:out[m['base_asset']+'USDT'].append({'exchange':m['exchange'],'instrument':m['symbol_on_exchange'],'oi_usd':x['value'],'update':x.get('update')})
    return dict(out)

def publish(rows,meta):
    payload={'updated':time.time(),**meta,'rankings':rows}
    tmp=WEB/'latest.tmp';tmp.write_text(json.dumps(payload,ensure_ascii=False,indent=1));tmp.replace(WEB/'latest.json')
    table=[]
    for r in rows[:100]:
        q=lambda x:html.escape(str(x)); funding=r['funding8_pct']; top=sorted(r['levels'],key=lambda x:x['scenario_usd'],reverse=True)[:3]
        cells=[r['symbol'],r['direction'],r['stage'],r['score'],f"{r['price']:.7g}",f"{r['oi15_pct']:+.2f}%",f"{funding:+.4f}%" if funding is not None else '—',f"${r['observed_liq_usd']:,.0f}",', '.join(f"{x['distance_pct']}% (~${x['scenario_usd']:,})" for x in top),', '.join(r['venues']),', '.join(r['flow_venues']) or '—']
        table.append('<tr>'+''.join('<td>'+q(x)+'</td>' for x in cells)+'</tr>')
    page='''<!doctype html><html lang="ru"><meta charset="utf-8"><meta http-equiv="refresh" content="30"><title>Squeeze Hunter</title><style>body{font:15px system-ui;background:#10151e;color:#e8edf5;padding:24px}table{border-collapse:collapse;width:100%;font-size:13px}td,th{padding:9px;border-bottom:1px solid #374151;text-align:left}th{color:#a5b4fc}a{color:#93c5fd}small{color:#aab5c5}</style><h1>Squeeze Hunter</h1><p>Скоринг эвристический. Уровни — модель, не реальные позиции. Ликвидации — только наблюдаемые события.</p>'''+f'<p>Обновлено UTC: {time.strftime("%Y-%m-%d %H:%M:%S",time.gmtime())} · рынков: {meta.get("selected",0)} · прогрев: {meta.get("warming",0)}</p><p><a href="latest.json">JSON / внешние источники / уровни</a></p><table><thead><tr>'+''.join('<th>'+x+'</th>' for x in ['Монета','Тип','Стадия','Score','Цена','OI 15m','Funding 8h','Ликв. 60s','Модельные уровни','OI биржи','Flow биржи'])+'</tr></thead><tbody>'+''.join(table)+'</tbody></table></html>'
    tmp=WEB/'index.tmp';tmp.write_text(page);tmp.replace(WEB/'index.html')

async def run(once=False):
    db=database(); history=load(db,time.time()); flow=Flow(); active=None; cooldown={}; external={}; external_at=0; next_cleanup=0
    for ts,s,d,stage in db.execute('SELECT ts,symbol,direction,stage FROM signals WHERE ts>? ORDER BY ts',(time.time()-600,)):
        cooldown[s,d]=(stage,ts)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12),connector=aiohttp.TCPConnector(limit=32)) as s:
        src=Sources(s)
        try:
            while True:
                start=time.monotonic(); markets=await src.collect(LIMIT,WATCH); now=time.time()
                grouped=defaultdict(dict)
                for m in markets:
                    if m.ts>=now-max(45,INTERVAL*2):grouped[m.symbol][m.venue]=m
                candidates=[(sym,sum(x.volume for x in vs.values())) for sym,vs in grouped.items() if len(vs)>=MIN_VENUES and (sum(x.volume for x in vs.values())>=MIN_VOLUME or sym in WATCH)]
                candidates.sort(key=lambda x:(x[0] in WATCH,x[1]),reverse=True)
                # Stable universe for the process; restart periodically to refresh top list. No phantom OI when feeds disappear.
                if active is None and candidates:
                    active={sym for sym,_ in candidates[:LIMIT]};flow.start(s,{v:sorted(sym for sym in active if v in grouped[sym]) for v in ('binance','bybit')})
                selected=active or set(); rows=[]; stored=[]; warming=0
                for sym in selected:
                    curr=grouped.get(sym,{})
                    if len(curr)<MIN_VENUES:continue
                    # Reject accidental same-ticker / multiplier mismatch and severe venue divergence.
                    med=median(x.price for x in curr.values());curr={v:m for v,m in curr.items() if abs(m.price/med-1)<.12}
                    if len(curr)<MIN_VENUES:continue
                    for v,m in curr.items():
                        q=history[sym][v];q.append(m);stored.append(m)
                    for q in history[sym].values():
                        while q and q[0].ts<now-HISTORY:q.popleft()
                    result=evaluate(sym,curr,history[sym],flow.read(sym,now),now,MIN_VENUES)
                    if not result:warming+=1
                    rows.extend(result)
                insert(db,stored); rows.sort(key=lambda r:r['score'],reverse=True)
                for row in rows:
                    stage=row['stage']; key=row['symbol'],row['direction'];prev,at=cooldown.get(key,('',0))
                    if stage=='WATCH':continue
                    if stage!=prev or now-at>=600:
                        cooldown[key]=(stage,now);db.execute('INSERT INTO signals(ts,symbol,direction,stage,price,payload) VALUES(?,?,?,?,?,?)',(now,row['symbol'],row['direction'],stage,row['price'],json.dumps(row)));db.commit();await notify(s,row)
                if now-external_at>=120 and rows and (CG or CA):
                    external_at=now;external={}
                    unique=list({r['symbol']:r for r in reversed(rows)}.values());unique.sort(key=lambda r:r['score'],reverse=True)
                    if CA:
                        try:external['coinalyze']=await coinalyze_check(s,unique)
                        except Exception as e:log.warning('Coinalyze: %s',type(e).__name__)
                    if CG:
                        maps={}
                        for r in unique[:3]:
                            try:maps[r['symbol']]=await coinglass_map(s,CG,r['symbol'])
                            except Exception as e:log.warning('CoinGlass %s: %s',r['symbol'],type(e).__name__)
                        external['coinglass']=maps
                publish(rows,{'selected':len(selected),'warming':warming,'available':len(grouped),'external':external,'external_at':external_at,'source_counts':{v:sum(m.venue==v for m in markets) for v in ('binance','bybit','okx','hyperliquid')}})
                if now>=next_cleanup:
                    outcomes(db,now);db.execute('DELETE FROM snapshots WHERE ts<?',(now-7*86400,));db.commit();next_cleanup=now+60
                log.info('Selected %d, warming %d, ranked %d',len(selected),warming,len(rows))
                if once:break
                await asyncio.sleep(max(1,INTERVAL-(time.monotonic()-start)))
        finally:await flow.close();db.close()

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--once',action='store_true');args=p.parse_args();asyncio.run(run(args.once))
