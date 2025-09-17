import sys, os, re, pathlib, datetime as dt
import pandas as pd
import s3fs

BUCKET   = os.getenv("S3_BUCKET", "nyc-lakehouse")
ENDPOINT = os.getenv("S3_ENDPOINT_URL") or ("http://minio:9000" if os.getenv("AIRFLOW_HOME") else "http://localhost:9000")
KEY      = os.getenv("AWS_ACCESS_KEY_ID", "minio")
SECRET   = os.getenv("AWS_SECRET_ACCESS_KEY", "minio123")

start = dt.date(2023, 1, 1)
end   = dt.date(2023, 1, 31)
expected_days = pd.date_range(start, end, freq="D").date

fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": ENDPOINT}, key=KEY, secret=SECRET)

parts = sorted(fs.glob(f"{BUCKET}/gold/daily_metrics/pickup_date=*/part-*.parquet"))

if not parts:
    print("[qc] No gold files found. Did you run silver→gold?")
    sys.exit(1)

def parse_date_from_path(p: str):
    m = re.search(r"pickup_date=(\d{4}-\d{2}-\d{2})", p)
    return pd.to_datetime(m.group(1)).date() if m else None

dfs = []
for p in parts:
    df = pd.read_parquet(
        f"s3://{p}",
        storage_options={"client_kwargs": {"endpoint_url": ENDPOINT}, "key": KEY, "secret": SECRET},
    )
    if "pickup_date" not in df.columns:
        df["pickup_date"] = parse_date_from_path(p)
    dfs.append(df)

df = pd.concat(dfs, ignore_index=True)

df["pickup_date"] = pd.to_datetime(df["pickup_date"]).dt.date
keep_cols = ["trips", "avg_trip_distance", "avg_total_amount", "free_trips", "pickup_date"]
df = df[[c for c in keep_cols if c in df.columns]]
df = df.sort_values("pickup_date")

issues = []

have_days = set(df["pickup_date"].unique().tolist())
missing   = [d for d in expected_days if d not in have_days]
extra     = [d for d in sorted(have_days) if d not in expected_days]
if missing:
    issues.append(f"Missing dates: {', '.join(map(str, missing))}")
if extra:
    issues.append(f"Unexpected dates present: {', '.join(map(str, extra))}")

if "trips" in df:
    bad_trips = df.loc[df["trips"] <= 0, ["pickup_date", "trips"]]
    if not bad_trips.empty:
        issues.append(f"{len(bad_trips)} day(s) have non-positive trips.")
else:
    issues.append("Column 'trips' missing.")

if "avg_trip_distance" in df and (df["avg_trip_distance"] <= 0).any():
    issues.append("Some days have non-positive avg_trip_distance.")
if "avg_total_amount" in df and (df["avg_total_amount"] < 0).any():
    issues.append("Some days have negative avg_total_amount.")

dest_dir = "/opt/airflow/docs" if os.getenv("AIRFLOW_HOME") else "docs"
pathlib.Path(dest_dir).mkdir(parents=True, exist_ok=True)
report_path = pathlib.Path(dest_dir) / "quality_report.md"

sample_rows = df.head(5).to_string(index=False) if not df.empty else "(no data)"

report = [
    "# Gold Quality Report (Jan 2023)",
    f"- Days found: {len(have_days)} (expected 31)",
    f"- Missing days: {len(missing)}",
    f"- Extra days: {len(extra)}",
    f"- Rows: {len(df)}",
    "",
    "## Sample (first 5 rows)",
    sample_rows,
    "",
    "## Result",
    ("- ✅ All checks passed." if not issues else "- ❌ Issues:\n  - " + "\n  - ".join(issues)),
]
report_text = "\n".join(report)

report_path.write_text(report_text)
print(f"[qc] Wrote report to {report_path}")
print("[qc]", "PASS" if not issues else "FAIL")
sys.exit(0 if not issues else 1)
