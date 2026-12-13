"""Job thử: kiểm tra Spark trên k3s đọc được Kafka và MinIO (Parquet do Kafka Connect ghi) qua executor."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()
print("executors:", spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1)

raw = spark.read.parquet("s3a://raw/topics/vehicle_positions/")
print("parquet vehicle_positions:", raw.count(), "dòng;", raw.select(F.countDistinct("entity_key")).first()[0], "xe")

k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka.busdelay.svc:9092")
     .option("subscribe", "trip_updates").option("startingOffsets", "earliest").load())
print("kafka trip_updates:", k.count(), "bản tin")
spark.stop()
