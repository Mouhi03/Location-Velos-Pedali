"""Configuration commune : SparkSession connectee au Master + acces S3A (MinIO)."""
import os
import time
from contextlib import contextmanager
from pyspark.sql import SparkSession

MASTER = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET = os.getenv("S3_SECRET_KEY", "minioadmin")
LAKE = os.getenv("LAKE_URI", "s3a://lake")


def get_spark(app_name, master=None, extra_conf=None):
    b = (SparkSession.builder.appName(app_name).master(master or MASTER)
         .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "jupyter"))
         .config("spark.driver.bindAddress", "0.0.0.0")
         .config("spark.executor.memory", "1g")
         .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
         .config("spark.hadoop.fs.s3a.access.key", S3_KEY)
         .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.sql.shuffle.partitions", "8"))
    for k, v in (extra_conf or {}).items():
        b = b.config(k, v)
    return b.getOrCreate()


@contextmanager
def timer(label, store=None):
    t0 = time.perf_counter()
    yield
    dt = time.perf_counter() - t0
    print(f"[TEMPS] {label}: {dt:.2f} s")
    if store is not None:
        store[label] = dt
