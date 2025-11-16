#!/usr/bin/env python3
import duckdb
import json
import os
import uuid
from pathlib import Path
from typing import Tuple

# ---------- GCS helpers ----------
try:
    from google.cloud import storage
    _GCS = storage.Client()
except Exception:
    _GCS = None

def _is_gs(p: str) -> bool:
    return isinstance(p, str) and p.startswith("gs://")

def _split_gs(uri: str) -> Tuple[str, str]:
    assert _is_gs(uri), f"Not a GCS URI: {uri}"
    rest = uri[5:]
    bkt, name = rest.split("/", 1)
    return bkt, name

def _gcs_download(gs_uri: str) -> str:
    assert _GCS is not None, "google-cloud-storage not available"
    b, n = _split_gs(gs_uri)
    local = f"/tmp/{uuid.uuid4()}_{os.path.basename(n)}"
    _GCS.bucket(b).blob(n).download_to_filename(local)
    return local

def _gcs_upload(local_path: str, gs_uri: str, content_type: str | None = None) -> None:
    assert _GCS is not None, "google-cloud-storage not available"
    b, n = _split_gs(gs_uri)
    _GCS.bucket(b).blob(n).upload_from_filename(local_path, content_type=content_type)

# ---------- misc ----------
def sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"

def _resolve_local(p: str) -> str:
    return str(Path(p).expanduser().resolve())

# ---------- main ----------
def run(
    ohlc: str,
    trades: str,
    fx_rates: str,
    out: str = "",
    memory_gb: float = 7.0,
    threads: int = 8,
    contract_size: float = 100000.0,
    step: float = 0.0001,
    fx_fallback_rate: float | None = None,
):
    # Map gs:// → /tmp/*; keep local paths as-is
    ohlc_path   = _gcs_download(ohlc)   if _is_gs(ohlc)   else _resolve_local(ohlc)
    trades_path = _gcs_download(trades) if _is_gs(trades) else _resolve_local(trades)
    fx_path     = _gcs_download(fx_rates) if _is_gs(fx_rates) else _resolve_local(fx_rates)
    out_path    = out.strip()

    con = duckdb.connect(database=":memory:")
    con.execute(f"PRAGMA memory_limit='{int(memory_gb)}GB';")
    con.execute("PRAGMA enable_progress_bar=true;")
    con.execute("PRAGMA enable_object_cache=true;")
    # OPTIMIZATION: Increase temp directory size if needed
    con.execute("PRAGMA temp_directory='/tmp';")
    if threads > 0:
        con.execute(f"PRAGMA threads={int(threads)};")

    print("Loading minute bars...")
    # OPTIMIZATION 1: Materialize as table, add index, use parallel CSV reading
    con.execute(f"""
        CREATE TABLE minute_bars AS
        SELECT
            date_trunc('minute', CAST(ts AS TIMESTAMP)) AS ts,
            CAST(open  AS DOUBLE) AS open,
            CAST(high  AS DOUBLE) AS high,
            CAST(low   AS DOUBLE) AS low,
            CAST(close AS DOUBLE) AS close
        FROM read_csv_auto(
            {sql_str(ohlc_path)},
            header=true,
            ignore_errors=true,
            parallel=true
        )
        WHERE ts IS NOT NULL
    """)
    con.execute("CREATE INDEX idx_bars_ts ON minute_bars(ts);")
    bars_count = con.execute("SELECT COUNT(*) FROM minute_bars").fetchone()[0]
    print(f"Loaded {bars_count:,} minute bars")

    print("Loading trades...")
    # OPTIMIZATION 2: Materialize as table with covering index
    con.execute(f"""
        CREATE TABLE trades AS
        SELECT
            CAST(position_id AS VARCHAR) AS position_id,
            date_trunc('minute', CAST(open_ts  AS TIMESTAMP)) AS open_ts,
            date_trunc('minute', CAST(close_ts AS TIMESTAMP)) AS close_ts,
            CAST(side AS INTEGER) AS side,
            CAST(size AS DOUBLE) AS size,
            CAST(entry_price AS DOUBLE) AS entry_price,
            CAST(close_price AS DOUBLE) AS close_price,
            CAST("Balance" AS DOUBLE) AS balance
        FROM read_csv_auto(
            {sql_str(trades_path)},
            header=true,
            ignore_errors=true,
            parallel=true
        )
        WHERE open_ts IS NOT NULL AND close_ts IS NOT NULL
    """)
    # Covering index for the BETWEEN join
    con.execute("CREATE INDEX idx_trades_timerange ON trades(open_ts, close_ts);")
    trades_count = con.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
    print(f"Loaded {trades_count:,} trades")

    row = con.execute("""
        SELECT balance
        FROM trades
        WHERE balance IS NOT NULL
        ORDER BY close_ts ASC
        LIMIT 1
    """).fetchone()
    if not row or row[0] is None:
        raise SystemExit("No non-null 'Balance' found in trades")
    baseline = float(row[0])
    print(f"Baseline balance: {baseline}")

    print("Creating bars window...")
    # OPTIMIZATION 3: Materialize bars_window with index
    con.execute("""
        CREATE TABLE bars_window AS
        WITH bounds AS (
            SELECT MIN(open_ts) AS lo, MAX(close_ts) AS hi FROM trades
        )
        SELECT m.*
        FROM minute_bars m, bounds b
        WHERE m.ts BETWEEN b.lo AND b.hi
    """)
    con.execute("CREATE INDEX idx_barswin_ts ON bars_window(ts);")
    bars_win_count = con.execute("SELECT COUNT(*) FROM bars_window").fetchone()[0]
    print(f"Bars window: {bars_win_count:,} rows")

    print("Loading FX rates...")
    con.execute(f"""
        CREATE TABLE fx_raw AS
        SELECT
            CAST(ts AS DATE) AS d,
            CAST(daily_average AS DOUBLE) AS rate
        FROM read_csv_auto(
            {sql_str(fx_path)},
            header=true,
            ignore_errors=true,
            parallel=true
        )
        WHERE d IS NOT NULL
    """)

    # OPTIMIZATION 4: Materialize calendar days
    con.execute("""
        CREATE TABLE cal_days AS
        SELECT DISTINCT CAST(date_trunc('day', ts) AS DATE) AS d
        FROM bars_window
        ORDER BY d
    """)

    print("Aligning FX rates...")
    if fx_fallback_rate is not None:
        fallback_sql = str(float(fx_fallback_rate))
    else:
        avg_row = con.execute("SELECT AVG(rate) FROM fx_raw WHERE rate IS NOT NULL").fetchone()
        if not avg_row or avg_row[0] is None:
            raise SystemExit("FX file has no usable rates")
        fallback_sql = str(float(avg_row[0]))

    # OPTIMIZATION 5: Simplified FX fill with table + index
    con.execute(f"""
        CREATE TABLE fx_daily AS
        WITH joined AS (
            SELECT c.d, r.rate
            FROM cal_days c
            LEFT JOIN fx_raw r USING(d)
        ),
        filled AS (
            SELECT d,
                COALESCE(
                    rate,
                    LAST_VALUE(rate IGNORE NULLS) OVER (ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    FIRST_VALUE(rate IGNORE NULLS) OVER (ORDER BY d ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING),
                    {fallback_sql}
                ) AS rate
            FROM joined
        )
        SELECT d, rate FROM filled
    """)
    con.execute("CREATE INDEX idx_fx_d ON fx_daily(d);")

    # OPTIMIZATION 6: Break down the massive query into stages
    print("Computing expanded trade-bar combinations...")
    
    # Pre-compute constants
    pip_value = contract_size * step
    
    # Stage 1: Create the expanded view but materialize it
    # This is the expensive BETWEEN join - do it once and store
    con.execute(f"""
        CREATE TABLE expanded_temp AS
        SELECT
            m.ts,
            CAST(date_trunc('day', m.ts) AS DATE) AS d,
            t.position_id,
            t.side,
            t.size,
            t.entry_price,
            t.close_price,
            t.open_ts,
            t.close_ts,
            m.low,
            m.high,
            CASE
                WHEN t.side = 1 THEN
                    CASE
                        WHEN m.ts = t.open_ts  THEN t.entry_price
                        WHEN m.ts = t.close_ts THEN t.close_price
                        ELSE m.low
                    END
                ELSE
                    CASE
                        WHEN m.ts = t.open_ts  THEN t.entry_price
                        WHEN m.ts = t.close_ts THEN t.close_price
                        ELSE m.high
                    END
            END AS price_worst
        FROM bars_window AS m
        JOIN trades AS t
            ON m.ts BETWEEN t.open_ts AND t.close_ts
    """)
    expanded_count = con.execute("SELECT COUNT(*) FROM expanded_temp").fetchone()[0]
    print(f"Expanded to {expanded_count:,} trade-bar combinations")
    
    # Stage 2: Aggregate to per-minute PnL (with FX join)
    print("Calculating per-minute PnL...")
    con.execute(f"""
        CREATE TABLE per_minute AS
        SELECT
            e.ts,
            SUM(
                e.side * e.size *
                ((e.price_worst - e.entry_price) / {step}) *
                ({pip_value} * fx.rate)
            ) AS pnl_worst
        FROM expanded_temp e
        JOIN fx_daily fx ON fx.d = e.d
        GROUP BY e.ts
    """)
    
    # Clean up temp table
    con.execute("DROP TABLE expanded_temp;")
    
    # Stage 3: Build full time series with account equity
    print("Building account equity series...")
    con.execute(f"""
        CREATE TABLE account AS
        SELECT
            b.ts,
            COALESCE(p.pnl_worst, 0.0) AS pnl_worst,
            {baseline} + COALESCE(p.pnl_worst, 0.0) AS account_equity
        FROM bars_window b
        LEFT JOIN per_minute p USING(ts)
        ORDER BY b.ts
    """)
    
    # Stage 4: Calculate running peak and drawdown
    print("Computing drawdown...")
    con.execute("""
        CREATE TABLE dd_series AS
        SELECT
            ts,
            pnl_worst,
            account_equity,
            MAX(account_equity) OVER (
                ORDER BY ts
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS run_peak,
            account_equity - MAX(account_equity) OVER (
                ORDER BY ts
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS drawdown
        FROM account
        ORDER BY ts
    """)

    # Find MDD
    mdd = con.execute("""
        SELECT ts, drawdown
        FROM dd_series
        ORDER BY drawdown ASC, ts ASC
        LIMIT 1
    """).fetchone()

    rows = con.execute("SELECT COUNT(*) FROM dd_series").fetchone()[0]
    print(f"Resulting series has {rows:,} rows")

    # Write output
    out_abs_local = None
    if out_path:
        stem = os.path.basename(out_path) or "dd_series.parquet"
        out_abs_local = str(Path("/tmp") / stem)

        if out_path.lower().endswith(".parquet"):
            print(f"Writing parquet...")
            con.execute(f"""
                COPY dd_series TO {sql_str(out_abs_local)} 
                (FORMAT PARQUET, COMPRESSION 'ZSTD', ROW_GROUP_SIZE 100000)
            """)
            if _is_gs(out_path):
                _gcs_upload(out_abs_local, out_path, content_type="application/octet-stream")
                print(f"Uploaded to {out_path}")
        elif out_path.lower().endswith(".csv"):
            print(f"Writing csv...")
            con.execute(f"COPY dd_series TO {sql_str(out_abs_local)} (HEADER, DELIMITER ',')")
            if _is_gs(out_path):
                _gcs_upload(out_abs_local, out_path, content_type="text/csv")
                print(f"Uploaded to {out_path}")
        else:
            raise SystemExit("Output must be .parquet or .csv")

    # Diagnostics
    diag = con.execute("""
        SELECT
            (SELECT COUNT(*) FROM cal_days) AS days_needed,
            (SELECT COUNT(*) FROM fx_raw) AS fx_rows_in_file,
            (SELECT COUNT(*) FROM fx_daily) AS fx_days_after_fill
    """).fetchone()
    
    summary = {
        "rows": rows,
        "start_balance": float(baseline),
        "mdd_value": float(mdd[1]) if mdd else None,
        "mdd_time": str(mdd[0]) if mdd else None,
        "contract_size": float(contract_size),
        "step": float(step),
        "input_stats": {
            "bars": bars_count,
            "trades": trades_count,
            "bars_window": bars_win_count,
            "expanded_combinations": expanded_count
        },
        "fx_stats": {
            "days_needed": int(diag[0]),
            "fx_rows_in_file": int(diag[1]),
            "fx_days_after_fill": int(diag[2]),
        },
        "output_path": out_path or None
    }
    print(json.dumps(summary, indent=2))

if __name__ == "__main__":
    ohlc    = os.environ.get("OHLC")
    trades  = os.environ.get("TRADES")
    fxr     = os.environ.get("FX_RATES")
    out     = os.environ.get("OUT", "")
    mem_gb  = float(os.environ.get("MEMORY_GB", "30"))
    threads = int(os.environ.get("THREADS", "8"))
    cs      = float(os.environ.get("CONTRACT_SIZE", "100000"))
    step    = float(os.environ.get("STEP", "0.0001"))
    fx_fb   = os.environ.get("FX_FALLBACK_RATE")
    fx_fb_f = float(fx_fb) if fx_fb not in (None, "") else None

    if not (ohlc and trades and fxr):
        raise SystemExit("Set OHLC, TRADES, FX_RATES env vars")

    run(
        ohlc=ohlc, trades=trades, fx_rates=fxr, out=out,
        memory_gb=mem_gb, threads=threads, contract_size=cs, step=step,
        fx_fallback_rate=fx_fb_f
    )
