# read_backtest_data.py
import pandas as pd
import os
import json

# ---------- core logic (unchanged except no argparse) ----------
def run(backtest: str, out: str) -> None:
    file_path = backtest.strip()
    out_file = out.strip()
    # Try lxml first; fallback to html5lib
    try:
        tables = pd.read_html(file_path, flavor="lxml")
    except Exception:
        tables = pd.read_html(file_path, flavor="html5lib")

    if tables:
        print(f"Tables found {len(tables)}")
        df_first_table = tables[1]
        print("First table content:")
        df_first_table.columns = df_first_table.iloc[0]
        df_first_table.drop([0], axis=0, inplace=True)
        print(df_first_table.head(5))
        df_first_table.to_csv(out_file, index=False)
    else:
        print("No tables found in the HTML file.")

# ---------- optional Cloud Function HTTP wrapper ----------
# Expects JSON: { "gcs_in": "gs://bucket/file.htm", "gcs_out": "gs://bucket/out.csv" }
def backtests_processor_http(request):  # GCF entrypoint
    from google.cloud import storage
    data = request.get_json(silent=True) or {}
    gcs_in  = data.get("gcs_in")
    gcs_out = data.get("gcs_out")
    if not gcs_in or not gcs_out:
        return ("Missing gcs_in or gcs_out", 400)

    client = storage.Client()
    in_bucket, in_name  = _split_gs(gcs_in)
    out_bucket, out_name = _split_gs(gcs_out)

    in_path  = "/tmp/in.htm"
    out_path = "/tmp/out.csv"

    client.bucket(in_bucket).blob(in_name).download_to_filename(in_path)
    run(in_path, out_path)
    client.bucket(out_bucket).blob(out_name).upload_from_filename(out_path, content_type="text/csv")

    return (json.dumps({"ok": True, "written": gcs_out}), 200)

def _split_gs(uri: str):
    assert uri.startswith("gs://"), f"Not a GCS URI: {uri}"
    no = uri[5:]
    b, n = no.split("/", 1)
    return b, n

# ---------- optional local main via ENV (no argparse) ----------
if __name__ == "__main__":
    backtest = os.environ.get("BACKTEST")
    out = os.environ.get("OUT")
    if not backtest or not out:
        raise SystemExit("Set BACKTEST and OUT env vars for local run.")
    run(backtest, out)

