# read_ohlc_data.py (replace run() only)
import pandas as pd
import json

def run(ohlc: str, out: str, chunksize: int = 2_000_000) -> None:
    # sniff header to infer columns
    head = pd.read_csv(ohlc, nrows=1)
    ncols = head.shape[1]
    if ncols > 6:
        cols = ['period','time','open','high','low','close','volume']
    elif ncols == 6:
        cols = ['period','time','open','high','low','close']
    else:
        raise ValueError(f"Unexpected column count ({ncols}) in OHLC file.")

    dtypes = {
        'period': 'string',
        'time': 'string',
        'open': 'float32',
        'high': 'float32',
        'low': 'float32',
        'close': 'float32',
    }
    if 'volume' in cols:
        dtypes['volume'] = 'float32'

    first = True
    for chunk in pd.read_csv(ohlc, chunksize=chunksize, dtype=dtypes):
        chunk.columns = cols
        chunk['ts'] = chunk['period'].astype(str) + ' ' + chunk['time'].astype(str)
        drops = ['period','time'] + (['volume'] if 'volume' in cols else [])
        chunk.drop(columns=drops, inplace=True)
        # add 2 pips to high
        chunk['high'] = chunk['high'] + 0.0002
        chunk.to_csv(out, mode='w' if first else 'a', index=False, header=first)
        first = False


# HTTP CF: { "gcs_in": "gs://bucket/ohlc.csv", "gcs_out": "gs://bucket/ohlc_norm.csv" }
def ohlc_processor_http(request):
    from google.cloud import storage
    data = request.get_json(silent=True) or {}
    gcs_in  = data.get("gcs_in")
    gcs_out = data.get("gcs_out")
    if not gcs_in or not gcs_out:
        return ("Missing gcs_in or gcs_out", 400)

    client = storage.Client()
    in_b, in_n = _split_gs(gcs_in)
    out_b, out_n = _split_gs(gcs_out)
    local_in  = "/tmp/ohlc.csv"
    local_out = "/tmp/ohlc_out.csv"

    client.bucket(in_b).blob(in_n).download_to_filename(local_in)
    run(local_in, local_out)
    client.bucket(out_b).blob(out_n).upload_from_filename(local_out, content_type="text/csv")
    return (json.dumps({"ok": True, "written": gcs_out}), 200)

def _split_gs(uri: str):
    assert uri.startswith("gs://"), f"Not a GCS URI: {uri}"
    no = uri[5:]
    b, n = no.split("/", 1)
    return b, n

if __name__ == "__main__":
    ohlc = os.environ.get("OHLC")
    out  = os.environ.get("OUT")
    if not ohlc or not out:
        raise SystemExit("Set OHLC and OUT env vars for local run.")
    run(ohlc, out)

