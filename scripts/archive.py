import os, argparse
from pathlib import Path
from datetime import date,timedelta
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from pathlib import Path
load_dotenv(Path(__file__).resolve().parents[1] / '.env')
p=argparse.ArgumentParser(); p.add_argument('day',type=date.fromisoformat); a=p.parse_args()
if a.day>=date.today(): p.error('Archive completed UTC days only')
folder=Path('archive')/f'day={a.day}'; folder.mkdir(parents=True,exist_ok=True)
out=folder/'snapshots.parquet'; tmp=folder/'snapshots.tmp'; writer=None; count=0
try:
    with psycopg.connect(os.getenv('OPTIONS_DSN','dbname=options_analytics_v0')) as c:
        with c.cursor(name='archive_stream') as cur:
            cur.execute('SELECT slot,observed_at,symbol,contract_symbol,expiration,side,strike,last_price,bid,ask,change,percent_change,volume,open_interest,implied_volatility,in_the_money,contract_size,currency,last_trade,underlying_price,underlying::text AS underlying,payload::text AS payload FROM opt.snapshots WHERE slot >= %s::date::timestamp AT TIME ZONE \'UTC\' AND slot < %s::date::timestamp AT TIME ZONE \'UTC\'',(a.day,a.day+timedelta(days=1)))
            names=[x.name for x in cur.description] if cur.description else None
            while rows:=cur.fetchmany(20000):
                names=names or [x.name for x in cur.description]
                schema=pa.schema([(n,pa.timestamp('us',tz='UTC') if n in ('slot','observed_at','last_trade') else pa.date32() if n=='expiration' else pa.bool_() if n=='in_the_money' else pa.string() if n in ('symbol','contract_symbol','side','contract_size','currency','underlying','payload') else pa.float64()) for n in names])
                table=pa.Table.from_pylist([dict(zip(names,r)) for r in rows],schema=schema)
                if writer is None: writer=pq.ParquetWriter(tmp,schema,compression='zstd')
                writer.write_table(table); count+=len(rows)
    if writer: writer.close(); writer=None; tmp.replace(out)
    print(f'Exported {count} rows; source retained')
finally:
    if writer: writer.close()
