"""#14 DoD: write and read a test Parquet at s3a://lake/tmp/ with spark-submit.

Run:  make smoke
"""
from spark_jobs.common.spark import get_spark

PATH = "s3a://lake/tmp/spark_smoke/"

spark = get_spark("s3a_smoke")
spark.range(1000).withColumnRenamed("id", "n").write.mode("overwrite").parquet(PATH)
count = spark.read.parquet(PATH).count()
print(f"Wrote and read back {count} rows at {PATH}")
assert count == 1000
print("SPARK S3A SMOKE TEST: OK")
spark.stop()
