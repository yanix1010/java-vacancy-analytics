import os
import subprocess
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import dotenv_values
from pyiceberg.catalog import load_catalog

PROJECT = Path.home() / "java-vacancy-pipeline"
BASE = Path(__file__).resolve().parent
CATALOG_DB = PROJECT / "hw6-iceberg/lakehouse_main/catalog_s3.db"
WAREHOUSE = "s3://hh-lake/hw6-main/warehouse"

settings = {**dotenv_values(PROJECT / ".env"), **os.environ}

access_key = settings.get("AWS_ACCESS_KEY_ID") or settings.get("RUSTFS_ACCESS_KEY")
secret_key = settings.get("AWS_SECRET_ACCESS_KEY") or settings.get("RUSTFS_SECRET_KEY")

assert access_key and secret_key
assert CATALOG_DB.is_file()

route = subprocess.check_output(
    ["ip", "route", "show", "default"], text=True
).split()

gateway = route[route.index("via") + 1]

S3_ENDPOINT = None

for endpoint in (f"http://{gateway}:9000", "http://127.0.0.1:9000"):
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            proxies={},
            connect_timeout=5,
            retries={"total_max_attempts": 2}
        )
    )
    try:
        client.head_bucket(Bucket="hh-lake")
        S3_ENDPOINT = endpoint
        break
    except Exception:
        continue

assert S3_ENDPOINT, "RustFS недоступен"

def open_catalog():
    return load_catalog(
        "hw6main",
        **{
            "type": "sql",
            "uri": f"sqlite:///{CATALOG_DB}",
            "warehouse": WAREHOUSE,
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": access_key,
            "s3.secret-access-key": secret_key,
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false"
        }
    )
