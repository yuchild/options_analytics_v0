import os, time, json, math, argparse, threading
from datetime import datetime, timezone, timedelta, date
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
import exchange_calendars as xc
import yfinance as yf
from dotenv import load_dotenv
from pathlib import Path
load_dotenv(Path(__file__).resolve().parents[1] / ".env")
STOCK=os.getenv('STOCK_DSN','dbname=stock_analytics_v0')
DB=os.getenv('OPTIONS_DSN','dbname=options_analytics_v0')
lock=threading.Lock(); next_request=0.0

def request(fn):
    global next_request
    for attempt in range(3):
        with lock:
            time.sleep(max(0,next_request-time.monotonic()))
            next_request=time.monotonic()+float(os.getenv('REQUEST_DELAY','1.5'))
        try: return fn()
        except Exception:
            if attempt==2: raise
            time.sleep(10*2**attempt)

def clean(v):
    if isinstance(v,dict): return {str(k):clean(x) for k,x in v.items()}
    if isinstance(v,(list,tuple)): return [clean(x) for x in v]
    if pd.isna(v): return None
    if hasattr(v,'isoformat'): return v.isoformat()
    if hasattr(v,'item'): return clean(v.item())
    if isinstance(v,float) and not math.isfinite(v): return None
    return v

COLS='slot observed_at symbol contract_symbol last_price bid ask change percent_change volume open_interest implied_volatility in_the_money last_trade payload mode'.split()
FIELDS='strike lastPrice bid ask change percentChange volume openInterest impliedVolatility inTheMoney contractSize currency lastTradeDate'.split()
INSERT=sql.SQL('INSERT INTO opt_v2.snapshots ({}) VALUES ({}) ON CONFLICT DO NOTHING').format(sql.SQL(',').join(map(sql.Identifier,COLS)),sql.SQL(',').join(sql.Placeholder()*len(COLS)))

def job(conn,rid,symbol,exp,status,n=0,error=None):
    conn.execute('INSERT INTO opt_v2.jobs(run_id,symbol,expiration,status,rows_written,error) VALUES (%s,%s,%s,%s,%s,%s)',(rid,symbol,exp,status,n,error))

def collect(symbol,rid,slot,deadline,mode):
    with psycopg.connect(DB,autocommit=True) as conn:
        ticker=yf.Ticker(symbol)
        try:
            if datetime.now(timezone.utc)>=deadline: raise TimeoutError('slot budget exhausted')
            exps=request(lambda:ticker.options)
            if not exps: raise ValueError('empty expiration list')
        except Exception as e:
            job(conn,rid,symbol,None,'failed',error=str(e)); return False
        limit=0 if mode=='daily' else int(os.getenv('V2_EXPIRATIONS','3')); exps=exps[:limit] if limit else exps
        ok=True
        for exp in exps:
            try:
                if datetime.now(timezone.utc)>=deadline: raise TimeoutError('slot budget exhausted')
                chain=request(lambda:ticker.option_chain(exp)); observed=datetime.now(timezone.utc)
                underlying=clean(getattr(chain,'underlying',None) or {})
                rows=[]; contracts=[]
                for side,frame in [('call',chain.calls),('put',chain.puts)]:
                    for raw in frame.to_dict('records'):
                        r=clean(raw)
                        contracts.append((symbol,r['contractSymbol'],exp,side,r.get('strike'),r.get('contractSize'),r.get('currency')))
                        rows.append([slot,observed,symbol,r['contractSymbol'],*[r.get(k) for k in 'lastPrice bid ask change percentChange volume openInterest impliedVolatility inTheMoney lastTradeDate'.split()],Jsonb(r),mode])
                if not rows: raise ValueError('empty chain')
                with conn.transaction():
                    conn.execute('INSERT INTO opt_v2.underlying_snapshots VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING',(symbol,observed,Jsonb(underlying),underlying.get('regularMarketPrice')))
                    with conn.cursor() as cur:
                        cur.executemany('INSERT INTO opt_v2.contracts VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',contracts)
                        cur.executemany(INSERT,rows)
                    job(conn,rid,symbol,exp,'success',len(rows))
            except Exception as e:
                ok=False; job(conn,rid,symbol,exp,'failed',error=str(e))
                if datetime.now(timezone.utc)>=deadline: break
        return ok

def main():
    p=argparse.ArgumentParser(); p.add_argument('--symbols',nargs='+'); p.add_argument('--test',action='store_true'); p.add_argument('--daily',action='store_true'); a=p.parse_args(); mode='test' if a.test else 'daily' if a.daily else 'intraday'
    now=datetime.now(timezone.utc); slot=now.replace(minute=now.minute//5*5,second=0,microsecond=0)
    day=pd.Timestamp(now).tz_convert('America/New_York').date(); cal=xc.get_calendar('XNYS')
    if not a.test:
        if day<date.fromisoformat(os.getenv('START_DATE','2026-11-27')) or not cal.is_session(str(day)): return
        if a.daily:
            if pd.Timestamp(now)<cal.session_close(str(day)): return
        elif not cal.session_open(str(day))<=pd.Timestamp(slot)<cal.session_close(str(day)): return
    elif not a.symbols: p.error('--test requires --symbols')
    if a.symbols: symbols=list(dict.fromkeys(a.symbols))
    else:
        with psycopg.connect(STOCK) as c: symbols=[r[0] for r in c.execute('SELECT DISTINCT symbol FROM mart.v_sector_top20_candidates_v2 ORDER BY symbol')]
        if len(symbols)!=220: raise ValueError(f'Expected 220 symbols, got {len(symbols)}')
        # Rotate priority each slot to avoid permanently starving later symbols.
        if mode=='intraday':
            priority=os.getenv('V2_PRIORITY','AAPL JPM XOM UNH CAT WMT AMZN GOOGL LIN NEE PLD').split()
            priority=[x for x in priority if x in symbols]
            others=[x for x in symbols if x not in priority]
            batch=(slot.minute//5)
            symbols=priority+others[batch::12]
    with psycopg.connect(DB,autocommit=True) as c:
        start=slot.date(); end=start+timedelta(days=1)
        c.execute(sql.SQL('CREATE TABLE IF NOT EXISTS opt_v2.{} PARTITION OF opt_v2.snapshots FOR VALUES FROM ({}) TO ({})').format(sql.Identifier('snap_'+start.strftime('%Y%m%d')),sql.Literal(start.isoformat()+' 00:00:00+00'),sql.Literal(end.isoformat()+' 00:00:00+00')))
        row=c.execute('INSERT INTO opt_v2.runs(slot,expected,mode) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING RETURNING id',(slot,len(symbols),mode)).fetchone()
        if not row: print('Slot already exists'); return
        rid=row[0]; succeeded=0
        with ThreadPoolExecutor(max_workers=int(os.getenv('WORKERS','3'))) as pool:
            futures=[pool.submit(collect,s,rid,slot,(now if a.test or a.daily else slot)+timedelta(minutes=240 if a.daily else 5),mode) for s in symbols]
            for f in as_completed(futures):
                try: succeeded+=int(f.result())
                except Exception as e: print('Worker error:',e)
        c.execute('UPDATE opt_v2.runs SET finished_at=now(),succeeded=%s,status=%s WHERE id=%s',(succeeded,'success' if succeeded==len(symbols) else 'partial',rid))
        print(f'Run {rid}: {succeeded}/{len(symbols)} complete')
        if succeeded!=len(symbols): raise SystemExit(1)
if __name__=='__main__': main()
