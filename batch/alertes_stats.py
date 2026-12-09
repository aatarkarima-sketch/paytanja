import sys
from pyspark.sql import functions as F
from common import get_spark

depuis = sys.argv[1] if len(sys.argv) > 1 else "1970-01-01 00:00:00"
spark = get_spark("alertes_stats")

spark.sql("""SELECT count(*) AS n, count(DISTINCT concat(tx_id, regle)) AS distincts
             FROM local.bronze.alertes""").show()

a = (spark.table("local.bronze.alertes")
     .filter(F.col("detecte_a") >= F.lit(depuis).cast("timestamp")))

# Une décision = alertes émises ensemble pour une même carte et une même règle.
# Latence de décision = détection - transaction la plus récente (celle qui déclenche).
dec = (a.groupBy("regle", "carte_id", "detecte_a")
         .agg(F.max("event_time").alias("t_declencheur"))
         .withColumn("lat", F.col("detecte_a").cast("double")
                            - F.col("t_declencheur").cast("double")))

nb = a.groupBy("regle").agg(F.count("*").alias("nb_alertes"))
lat = dec.groupBy("regle").agg(
    F.count("*").alias("nb_decisions"),
    F.round(F.avg("lat"), 2).alias("lat_moy_s"),
    F.round(F.percentile_approx("lat", 0.5), 2).alias("lat_p50_s"),
    F.round(F.percentile_approx("lat", 0.95), 2).alias("lat_p95_s"),
    F.round(F.max("lat"), 2).alias("lat_max_s"))
nb.join(lat, "regle").show()

# Ancienne mesure (par transaction, depuis la plus ancienne de la fenêtre)
(a.withColumn("l", F.col("detecte_a").cast("double") - F.col("event_time").cast("double"))
  .groupBy("regle")
  .agg(F.round(F.percentile_approx("l", 0.95), 2).alias("lat_p95_par_transaction_s"))
  .show())
