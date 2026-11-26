SELECT * FROM opt.runs ORDER BY slot DESC LIMIT 15;
SELECT symbol,status,count(*) AS expiration_jobs,sum(rows_written) AS reported_rows FROM opt.jobs WHERE run_id=(SELECT max(id) FROM opt.runs) GROUP BY symbol,status ORDER BY symbol;
SELECT slot,count(DISTINCT symbol) AS symbols,count(*) AS contracts,min(observed_at),max(observed_at) FROM opt.snapshots WHERE slot>=now()-interval '1 day' GROUP BY slot ORDER BY slot DESC;
