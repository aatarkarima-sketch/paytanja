from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder.appName("bronze")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", "/warehouse")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bronze")
spark.sql("""
CREATE TABLE IF NOT EXISTS local.bronze.transactions (
  tx_id STRING, carte_id STRING, montant DOUBLE, ville STRING,
  lat DOUBLE, lon DOUBLE, commercant_id STRING,
  event_time TIMESTAMP, fraude_injectee STRING
) USING iceberg
""")

schema = StructType([
    StructField("tx_id", StringType()), StructField("carte_id", StringType()),
    StructField("montant", DoubleType()), StructField("ville", StringType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("commercant_id", StringType()),
    StructField("event_time", StringType()),
    StructField("fraude_injectee", StringType()),
])

def vers_bronze(batch_df, batch_id):
    batch_df.dropDuplicates(["tx_id"]).createOrReplaceTempView("lot")
    batch_df.sparkSession.sql("""
        MERGE INTO local.bronze.transactions t
        USING lot s ON t.tx_id = s.tx_id
        WHEN NOT MATCHED THEN INSERT *
    """)

flux = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
    .option("subscribe", "transactions")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 2000)
    .load()
    .select(from_json(col("value").cast("string"), schema).alias("j"))
    .select("j.*")
    .withColumn("event_time", to_timestamp("event_time")))

(flux.writeStream
    .foreachBatch(vers_bronze)
    .option("checkpointLocation", "/checkpoints/bronze")
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination())
