import sys
from pyspark.sql import functions as F
from common import get_spark

jour = sys.argv[1]
spark = get_spark("quality_check")

df = (spark.table("local.silver.transactions")
      .filter(F.col("jour") == F.to_date(F.lit(jour))))

r = df.agg(
    F.count("*").alias("total"),
    F.countDistinct("tx_id").alias("distincts"),
    F.sum(F.when(F.col("tx_id").isNull() | F.col("carte_id").isNull(), 1)
           .otherwise(0)).alias("cles_nulles"),
    F.sum(F.when(F.col("montant").isNull() | (F.col("montant") <= 0), 1)
           .otherwise(0)).alias("montants_invalides"),
    F.sum(F.when(F.col("ville").isNull() | F.col("event_time").isNull(), 1)
           .otherwise(0)).alias("champs_manquants"),
).first()

total = r["total"]
erreurs = []
if total == 0:
    erreurs.append("aucune transaction pour ce jour")
if r["distincts"] != total:
    erreurs.append(f"doublons de tx_id : {total - r['distincts']}")
if (r["cles_nulles"] or 0) > 0:
    erreurs.append(f"tx_id ou carte_id nuls : {r['cles_nulles']}")
if (r["montants_invalides"] or 0) > 0:
    erreurs.append(f"montants nuls ou négatifs : {r['montants_invalides']}")
if (r["champs_manquants"] or 0) > 0:
    erreurs.append(f"ville ou event_time manquants : {r['champs_manquants']}")

print(f"QUALITE {jour} : {total} lignes")
if erreurs:
    raise Exception("QUALITE KO -> " + " | ".join(erreurs))
print("QUALITE OK")
