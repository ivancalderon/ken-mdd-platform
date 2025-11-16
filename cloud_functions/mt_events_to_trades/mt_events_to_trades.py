# mt_events_to_trades.py
import pandas as pd
import os
import json

def pair_trades(df: pd.DataFrame) -> pd.DataFrame:
    opens = (
        df[df["Type"].isin(["buy", "sell"])]
        .sort_values(["Order", "Time"])
        .groupby("Order", as_index=False)
        .first()
        .rename(columns={"Time": "open_ts", "Price": "entry_price"})
        .drop(columns=["Balance"])
    )
    closes = (
        df[df["Type"].eq("close")]
        .sort_values(["Order", "Time"])
        .groupby("Order", as_index=False)
        .first()
        .rename(columns={"Time": "close_ts", "Price": "close_price"})
        .drop(columns=["Type", "Size"])
    )
    paired = opens.merge(closes, on="Order", how="inner")
    paired["side"] = paired["Type"].map(lambda t: 1 if t == "buy" else -1).astype("int8")
    paired["position_id"] = paired["Order"]
    out = paired[["position_id", "open_ts", "close_ts", "side", "Size", "entry_price", "close_price", "Balance"]].copy()
    out = out.rename(columns={"Size": "size"})
    out["open_ts"] = pd.to_datetime(out["open_ts"]).dt.floor("min")
    out["close_ts"] = pd.to_datetime(out["close_ts"]).dt.floor("min")
    out["size"] = pd.to_numeric(out["size"], errors="coerce")
    out["entry_price"] = pd.to_numeric(out["entry_price"], errors="coerce")
    out["close_price"] = pd.to_numeric(out["close_price"], errors="coerce")
    return out.reset_index(drop=True)

def run(input_path: str, output_path: str) -> None:
    df = pd.read_csv(input_path, usecols=["Time", "Type", "Order", "Size", "Price", "Balance"])
    df["Time"] = pd.to_datetime(df["Time"], errors="coerce")
    df["Type"] = df["Type"].astype(str).str.strip().str.lower()
    trades = pair_trades(df)
    trades.to_csv(output_path, index=False)
    print(f"Wrote {len(trades)} trades → {output_path}")

# HTTP CF: { "gcs_in": "gs://bucket/events.csv", "gcs_out": "gs://bucket/trades.csv" }
def mt_events_to_trades_http(request):
    from google.cloud import storage
    data = request.get_json(silent=True) or {}
    gcs_in  = data.get("gcs_in")
    gcs_out = data.get("gcs_out")
    if not gcs_in or not gcs_out:
        return ("Missing gcs_in or gcs_out", 400)

    client = storage.Client()
    in_b, in_n   = _split_gs(gcs_in)
    out_b, out_n = _split_gs(gcs_out)
    local_in  = "/tmp/events.csv"
    local_out = "/tmp/trades.csv"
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
    in_p  = os.environ.get("IN")
    out_p = os.environ.get("OUT")
    if not in_p or not out_p:
        raise SystemExit("Set IN and OUT env vars for local run.")
    run(in_p, out_p)

