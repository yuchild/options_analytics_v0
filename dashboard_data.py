"""Read-only, bounded queries shared by notebook and Streamlit."""
import os
from pathlib import Path
from datetime import datetime, timedelta, timezone
import pandas as pd
import psycopg
from dotenv import load_dotenv
import exchange_calendars as xc
load_dotenv(Path(__file__).resolve().parent / '.env')

def query(sql, params=(), stock=False):
    key = 'STOCK_DSN' if stock else 'OPTIONS_DSN'
    default = 'dbname=stock_analytics_v0' if stock else 'dbname=options_analytics_v0'
    with psycopg.connect(os.getenv(key, default), connect_timeout=8, options='-c default_transaction_read_only=on -c statement_timeout=45000') as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])

def universe():
    return query('SELECT DISTINCT symbol, sector_name, sector_rank FROM mart.v_sector_top20_candidates_v2 ORDER BY sector_name, sector_rank, symbol', stock=True)

def bounds(day):
    start = pd.Timestamp(day, tz='America/New_York')
    return start.to_pydatetime(), (start + pd.DateOffset(days=1)).to_pydatetime()

def today():
    return pd.Timestamp.now(tz='America/New_York').date()

def storage():
    return query('SELECT current_database() AS database, pg_database_size(current_database()) AS bytes'), query("SELECT relname AS relation, pg_total_relation_size(relid) AS bytes FROM pg_stat_user_tables WHERE schemaname='opt_v2' ORDER BY bytes DESC")

def stock_storage():
    return query('SELECT current_database() AS database, pg_database_size(current_database()) AS bytes', stock=True)

def updates(day):
    return query("""SELECT mode, count(*) AS observations, count(DISTINCT slot) AS slots, count(DISTINCT symbol) AS stocks, count(DISTINCT contract_symbol) AS contracts, max(observed_at) AS latest_observation, percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM observed_at-last_trade)/60) AS median_last_trade_age_minutes FROM opt_v2.snapshots WHERE slot >= %s AND slot < %s AND mode <> 'test' GROUP BY mode""", bounds(day))

def stability():
    cal=xc.get_calendar('XNYS'); now=pd.Timestamp.now(tz='UTC'); day=today()
    sessions=cal.sessions_in_range(str(day-timedelta(days=14)),str(day))[-2:]
    rows=[]; frames=[]
    for session in sessions:
        d=session.date(); start,end=bounds(d)
        r=query("SELECT id, slot, mode, expected, succeeded, status, extract(epoch FROM finished_at-started_at)::float AS seconds FROM opt_v2.runs WHERE slot >= %s AND slot < %s AND mode <> 'test' ORDER BY slot",(start,end))
        frames.append(r)
        expected=pd.date_range(cal.session_open(session),cal.session_close(session),freq='5min',inclusive='left'); expected=expected[expected<=now]
        actual=r[r['mode']=='intraday']; recorded=set(pd.to_datetime(actual.slot,utc=True)); planned=set(expected)
        rows.append(dict(session=str(d), scheduled=len(planned), recorded=len(recorded & planned), missing=len(planned-recorded), successful_runs=int((actual.status=='success').sum()), partial_runs=int((actual.status=='partial').sum()), stock_success_pct=100*actual.succeeded.sum()/actual.expected.sum() if actual.expected.sum() else None, average_seconds=actual.seconds.mean()))
    return pd.DataFrame(rows),pd.concat(frames,ignore_index=True)

def failures():
    return query("SELECT j.symbol,j.error,count(*) AS failures,max(r.slot) AS latest FROM opt_v2.jobs j JOIN opt_v2.runs r ON r.id=j.run_id WHERE r.mode <> 'test' AND r.slot >= now()-interval '14 days' AND j.status <> 'success' GROUP BY j.symbol,j.error ORDER BY failures DESC")

def expiries(symbol):
    return query("SELECT DISTINCT c.expiration FROM opt_v2.contracts c WHERE c.symbol=%s AND EXISTS (SELECT 1 FROM opt_v2.snapshots s WHERE s.symbol=c.symbol AND s.contract_symbol=c.contract_symbol AND s.mode <> 'test') ORDER BY c.expiration",(symbol,))

def contracts(symbol, expiry):
    return query("SELECT contract_symbol,side,strike FROM opt_v2.contracts WHERE symbol=%s AND expiration=%s ORDER BY side,strike",(symbol,expiry))

def history(symbol, contract, days=30):
    return query("""SELECT observed_at,mode,last_price,bid,ask,midpoint,volume,open_interest,implied_volatility,underlying_price,last_trade,extract(epoch FROM last_trade_age)/60 AS trade_age_minutes FROM opt_v2.measures WHERE symbol=%s AND contract_symbol=%s AND slot >= now()-(%s * interval '1 day') AND mode <> 'test' ORDER BY observed_at""",(symbol,contract,days))

def sector_trends(days=7):
    u=universe().sort_values(['sector_name','sector_rank','symbol']).drop_duplicates(['sector_name','symbol']).groupby('sector_name').head(3)
    symbols=u.symbol.tolist()
    if not symbols: return u,pd.DataFrame()
    data=query("""SELECT symbol,slot,mode,side, max(observed_at) AS observed_at, avg(underlying_price) AS stock_price, avg(implied_volatility) FILTER (WHERE implied_volatility>0) AS mean_iv, sum(volume) AS reported_volume, sum(open_interest) AS open_interest, avg(spread) FILTER (WHERE bid>0 AND ask>=bid) AS mean_spread, count(*) AS contracts FROM opt_v2.measures WHERE symbol=ANY(%s) AND slot>=now()-(%s * interval '1 day') AND mode <> 'test' GROUP BY symbol,slot,mode,side ORDER BY slot""",(symbols,days))
    return u,data.merge(u,on='symbol',how='left')

def market_status():
    cal=xc.get_calendar('XNYS'); d=today(); now=pd.Timestamp.now(tz='UTC')
    return 'Regular session open' if cal.is_session(str(d)) and cal.session_open(str(d))<=now<cal.session_close(str(d)) else 'Regular session closed'
