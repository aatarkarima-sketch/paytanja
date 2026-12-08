import sys
from pyspark.sql import functions as F
from common import get_spark

jour = sys.argv[1]
spark = get_spark("silver_to_gold")

spark.sql("CREATE NAMESPACE IF NOT EXISTS local.gold")
spark.sql("""
CREATE TABLE IF NOT EXISTS local.gold.kpi_jour_ville (
  jour DATE, ville STRING, nb_transactions BIGINT, montant_total DOUBLE,
  nb_alertes_montant_anormal BIGINT, nb_alertes_rafale BIGINT
) USING iceberg PARTITIONED BY (jour)
""")

silver = (spark.table("local.silver.transactions")
          .filter(F.col("jour") == F.to_date(F.lit(jour))))

kpi = (silver.groupBy("jour", "ville")
       .agg(F.count("*").alias("nb_transactions"),
            F.round(F.sum("montant"), 2).alias("montant_total")))

# Alertes : la table bronze.alertes sera créée par le streaming (étape 4).
# Tant qu'elle n'existe pas, les compteurs valent 0.
if spark.catalog.tableExists("local.bronze.alertes"):
    al = (spark.table("local.bronze.alertes")
          .dropDuplicates(["tx_id", "regle"])
          .join(silver.select("tx_id", "ville"), "tx_id")
          .groupBy("ville")
          .agg(F.sum(F.when(F.col("regle") == "montant_anormal", 1).otherwise(0))
                .alias("nb_alertes_montant_anormal"),
               F.sum(F.when(F.col("regle") == "rafale", 1).otherwise(0))
                .alias("nb_alertes_rafale")))
    kpi = (kpi.join(al, "ville", "left")
              .fillna(0, subset=["nb_alertes_montant_anormal", "nb_alertes_rafale"]))
else:
    kpi = (kpi.withColumn("nb_alertes_montant_anormal", F.lit(0).cast("bigint"))
              .withColumn("nb_alertes_rafale", F.lit(0).cast("bigint")))

kpi = kpi.select("jour", "ville", "nb_transactions", "montant_total",
                 F.col("nb_alertes_montant_anormal").cast("bigint"),
                 F.col("nb_alertes_rafale").cast("bigint"))
kpi.writeTo("local.gold.kpi_jour_ville").overwritePartitions()

# Moyenne par carte (tout l'historique Silver), remplacée à chaque exécution
moy = (spark.table("local.silver.transactions")
       .groupBy("carte_id")
       .agg(F.round(F.avg("montant"), 2).alias("moyenne_montant"),
            F.round(F.percentile_approx("montant", 0.5), 2).alias("mediane_montant"),
            F.count("*").alias("nb_transactions"))
       .withColumn("maj", F.current_timestamp()))
moy.writeTo("local.gold.moyenne_carte").createOrReplace()

print(f"GOLD {jour} : {kpi.count()} lignes KPI, {moy.count()} cartes")
