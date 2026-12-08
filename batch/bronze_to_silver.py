import sys
from pyspark.sql import functions as F
from common import get_spark

jour = sys.argv[1]
spark = get_spark("bronze_to_silver")

spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")
spark.sql("""
CREATE TABLE IF NOT EXISTS local.silver.transactions (
  tx_id STRING, carte_id STRING, montant DOUBLE, ville STRING,
  lat DOUBLE, lon DOUBLE, commercant_id STRING,
  event_time TIMESTAMP, fraude_injectee STRING, jour DATE
) USING iceberg PARTITIONED BY (jour)
""")

df = (spark.table("local.bronze.transactions")
      .withColumn("jour", F.to_date("event_time"))
      .filter(F.col("jour") == F.to_date(F.lit(jour)))
      .dropDuplicates(["tx_id"]))

# Idempotent : remplace uniquement la partition du jour
df.writeTo("local.silver.transactions").overwritePartitions()
print(f"SILVER {jour} : {df.count()} lignes")
