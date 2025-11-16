# read_usd_rates.py
import pandas as pd
import os
import json

def run(usd: str) -> None:
    file_path = usd.strip()
    df = pd.read_csv(file_path)
    if df.shape[1] > 6:
        new_column_names = ['period', 'time', 'open', 'high', 'low', 'close', 'volume']
    elif df.shape[1] == 6:
        new_column_names = ['period', 'time', 'open', 'high', 'low', 'close']
    else:
        raise ValueError("Unexpected column count in USD rates file.")

    df.columns = new_column_names
    df.loc[:, 'ts'] = df.loc[:, 'period'].astype(str) + ' ' + df.loc[:, 'time'].astype(str)
    if 'volume' in df.columns:
        columns_to_drop = ['period', 'time', 'volume']
    else:
        columns_to_drop = ['period', 'time']
    df.drop(columns=columns_to_drop, inplace=True)
    df.set_index('ts', inplace=True)

    # Preserve original behavior
    import os as _os
    if _os.path.basename(file_path).startswith("USD"):
        df.loc[:, 'daily_average'] = 1.0 / df.mean(axis=1)
    else:
        df.loc[:, 'daily_average'] = df.mean(axis=1)

    print("First 5 rows of the data:")
    print(df.head(5))
    df.drop(columns=['open', 'high', 'low', 'close'], inplace=True)
    df.to_csv(file_path, index=True)

# HTTP CF: { "gcs_in": "gs://bucket/usd_rates.csv" } (in-place overwrite to same GCS object)
def usd_rates_processor_http(request):
    from google.cloud import storage
    data = request.get_json(silent=True) or {}
    gcs_in  = data.get("gcs_in")
    gcs_out = data.get("gcs_out")  # may be None; we’ll default it
    delete_in = bool(data.get("delete_input_after_success"))

    if not gcs_in:
        return ("Missing gcs_in", 400)

    in_bucket, in_name = _split_gs(gcs_in)

    # Default OUT: same bucket → normalized/usd_daily.csv
    if not gcs_out:
        gcs_out = f"gs://{in_bucket}/normalized/usd_daily.csv"
    out_bucket, out_name = _split_gs(gcs_out)

    # Safety: refuse to overwrite input
    if gcs_in == gcs_out:
        return (json.dumps({
            "error": "gcs_out must differ from gcs_in; refusing to overwrite the input.",
            "hint": f"Try: gs://{in_bucket}/normalized/usd_daily.csv"
        }), 400)

    client = storage.Client()

    # Work in /tmp; keep original basename (not required, but nice for debugging)
    local_in = f"/tmp/{os.path.basename(in_name)}"
    client.bucket(in_bucket).blob(in_name).download_to_filename(local_in)

    # Process locally
    run(local_in)

    # Upload to OUT path
    client.bucket(out_bucket).blob(out_name).upload_from_filename(local_in, content_type="text/csv")

    # Optionally delete raw input
    if delete_in:
        client.bucket(in_bucket).blob(in_name).delete()

    return (json.dumps({"ok": True, "written": gcs_out}), 200)

def _split_gs(uri: str):
    assert uri.startswith("gs://"), f"Not a GCS URI: {uri}"
    no = uri[5:]
    b, n = no.split("/", 1)
    return b, n

if __name__ == "__main__":
    usd = os.environ.get("USD")
    if not usd:
        raise SystemExit("Set USD env var for local run.")
    run(usd)

