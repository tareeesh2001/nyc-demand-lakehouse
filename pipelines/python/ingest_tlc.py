import os
import requests
import s3fs
from urllib.parse import urljoin

# Read config from env (set in your .env)
BUCKET   = os.getenv("S3_BUCKET", "nyc-lakehouse")
ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
KEY      = os.getenv("AWS_ACCESS_KEY_ID", "minio")
SECRET   = os.getenv("AWS_SECRET_ACCESS_KEY", "minio123")

# Choose month/year (change later as you like)
YEAR  = 2023
MONTH = 1

base  = "https://d37ci6vzurychx.cloudfront.net/trip-data/"
fname = f"yellow_tripdata_{YEAR}-{MONTH:02d}.parquet"
url   = urljoin(base, fname)

print(f"[ingest] Downloading {url}")
resp = requests.get(url, timeout=60)
resp.raise_for_status()

dst = f"s3://{BUCKET}/bronze/tlc/year={YEAR}/month={MONTH:02d}/{fname}"
print(f"[ingest] Writing to {dst} via {ENDPOINT}")

fs = s3fs.S3FileSystem(
    client_kwargs={"endpoint_url": ENDPOINT},
    key=KEY, secret=SECRET
)

with fs.open(dst, "wb") as f:
    f.write(resp.content)

print("[ingest] Done.")
