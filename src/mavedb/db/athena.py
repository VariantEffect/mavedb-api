import os

from botocore.config import Config
from sqlalchemy.engine import create_engine

AWS_REGION_NAME = os.getenv("AWS_REGION_NAME", "us-west-2")
ATHENA_SCHEMA_NAME = os.getenv("ATHENA_SCHEMA_NAME", "default")
ATHENA_S3_STAGING_DIR = os.getenv("ATHENA_S3_STAGING_DIR")

ATHENA_URL = "awsathena+rest://:@athena.{region_name}.amazonaws.com:443/{schema_name}?s3_staging_dir={s3_staging_dir}"

ATHENA_CONNECT_TIMEOUT = float(os.getenv("ATHENA_CONNECT_TIMEOUT", "10"))
ATHENA_READ_TIMEOUT = float(os.getenv("ATHENA_READ_TIMEOUT", "60"))
"""Seconds botocore waits on each Athena API call. A query makes many calls, one per status poll and page of
results, so these don't bound the query as a whole."""

engine = create_engine(
    ATHENA_URL.format(
        region_name=AWS_REGION_NAME,
        schema_name=ATHENA_SCHEMA_NAME,
        s3_staging_dir=ATHENA_S3_STAGING_DIR,
    ),
    connect_args={"config": Config(connect_timeout=ATHENA_CONNECT_TIMEOUT, read_timeout=ATHENA_READ_TIMEOUT)},
)
