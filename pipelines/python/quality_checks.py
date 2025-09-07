import sys, pathlib, datetime as dt
import pandas as pd
import s3fs

ENDPOINT = "http://localhost:9000"
KEY      = "minio"
SECRET   = "minio123"
BUCKET   = "nyc-lakehouse"

start = dt.date(2023, 1, 1)
end   = dt.date(2023, 1, 31)
expected_days = pd.date_range(start, end, freq="D").date

fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": ENDPOINT}, key=KEY, secret=SECRET)
parts = fs.glob(f"{BUCKET}/gold/daily_metrics/pickup_date=*/part-*.parquet")
if not parts:
    print("[qc] No gold files found. Did you run silver→gold?")
    sys.exit(1)

# Read and combine
dfs = [pd.read_parquet(f"s3://{p}", storage_options={"client_kwargs":{"endpoint_url":ENDPOINT}, "key":KEY, "secret":SECRET}) for p in parts]
df = pd.concat(dfs, ignore_index=True)
df["pickup_date"] = pd.to_datetime(df["pickup_date"]).dt.date
df = df.sort_values("pickup_date")

# Checks
issues = []

# 1) Date coverage
have_days = set(df["pickup_date"].unique().tolist())
missing   = [d for d in expected_days if d not in have_days]
extra     = [d for d in sorted(have_days) if d not in expected_days]
if missing:
    issues.append(f"Missing dates: {', '.join(map(str, missing))}")
if extra:
    issues.append(f"Unexpected dates present: {', '.join(map(str, extra))}")

# 2) Trips positive each day
bad_trips = df.loc[df["trips"] <= 0, ["pickup_date","trips"]]
if not bad_trips.empty:
    issues.append(f"{len(bad_trips)} day(s) have non-positive trips.")

# 3) Reasonable ranges (tweak if you like)
if (df["avg_trip_distance"] <= 0).any():
    issues.append("Some days have non-positive avg_trip_distance.")
if (df["avg_total_amount"] < 0).any():
    issues.append("Some days have negative avg_total_amount.")

# Write a small report
report = [
    "# Gold Quality Report (Jan 2023)",
    f"- Days found: {len(have_days)} (expected 31)",
    f"- Missing days: {len(missing)}",
    f"- Extra days: {len(extra)}",
    f"- Rows: {len(df)}",
    "",
    "## Sample (first 5 rows)",
    df.head().to_string(index=False),
    "",
]

if issues:
    report.append("## Issues")
    report += [f"- {i}" for i in issues]
else:
    report.append("## Result")
    report.append("- ✅ All checks passed.")

out_path = pathlib.Path("docs/quality_report.md")
out_path.parent.mkdir(parents=True, exist_ok=True)
out_path.write_text("\n".join(report), encoding="utf-8")

print("[qc] Wrote report to docs/quality_report.md")
print("[qc] " + ("FAIL" if issues else "PASS"))
sys.exit(1 if issues else 0)
