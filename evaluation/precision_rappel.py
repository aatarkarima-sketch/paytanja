import sys
from pyspark.sql import SparkSession, functions as F

if len(sys.argv) < 3:
    sys.exit("usage : precision_rappel.py 'AAAA-MM-JJ HH:MM:SS' 'AAAA-MM-JJ HH:MM:SS'")
debut, fin = sys.argv[1], sys.argv[2]

spark = (SparkSession.builder.appName("evaluation")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", "/warehouse")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

def fenetre(df):
    return df.filter((F.col("event_time") >= F.lit(debut).cast("timestamp"))
                     & (F.col("event_time") < F.lit(fin).cast("timestamp")))

def pct(x):
    return "n/a" if x is None else f"{100 * x:.1f}%"

silver = fenetre(spark.table("local.silver.transactions")).select(
    "tx_id", "carte_id", "montant", "event_time", "fraude_injectee").cache()
n = silver.count()
if n == 0:
    sys.exit("Aucune transaction Silver dans la fenetre : lancez make silver JOUR=... d'abord.")
alertes = (fenetre(spark.table("local.bronze.alertes"))
           .select("tx_id", "regle").dropDuplicates(["tx_id", "regle"]))
silver.createOrReplaceTempView("tx_eval")
alertes.createOrReplaceTempView("alertes_eval")

print("=" * 80)
print(f"FENETRE : {debut} -> {fin} (UTC)")
print(f"Transactions dans Silver : {n}")
silver.groupBy("fraude_injectee").count().orderBy("fraude_injectee").show()
orph = alertes.join(silver.select("tx_id"), "tx_id", "left_anti").count()
print(f"Alertes sans transaction dans Silver : {orph}  (doit etre 0, sinon Bronze/Silver pas a jour)")

# ---------- 1. Precision / rappel des regles deployees (requete Spark sur Silver) ----------
res = spark.sql("""
WITH regles AS (SELECT 'montant_anormal' AS regle UNION ALL SELECT 'rafale' AS regle)
SELECT r.regle,
  count_if(a.tx_id IS NOT NULL) AS alertes,
  count_if(a.tx_id IS NOT NULL AND s.fraude_injectee = r.regle) AS vp,
  count_if(a.tx_id IS NOT NULL AND s.fraude_injectee IS NULL) AS fp_legit,
  count_if(a.tx_id IS NOT NULL AND s.fraude_injectee IS NOT NULL
           AND s.fraude_injectee <> r.regle) AS fp_autre,
  count_if(s.fraude_injectee = r.regle) AS fraudes,
  count_if(s.fraude_injectee = r.regle AND a.tx_id IS NULL) AS manquees
FROM regles r CROSS JOIN tx_eval s
LEFT JOIN alertes_eval a ON a.tx_id = s.tx_id AND a.regle = r.regle
GROUP BY r.regle ORDER BY r.regle
""").collect()

print("\nPRECISION / RAPPEL PAR REGLE (regles deployees en streaming)")
print(f"{'regle':<16}{'alertes':>8}{'VP':>7}{'FP legit':>9}{'FP autre':>9}"
      f"{'fraudes':>8}{'manquees':>9}{'precision':>10}{'rappel':>8}{'F1':>8}")
for r in res:
    p = r.vp / r.alertes if r.alertes else None
    c = r.vp / r.fraudes if r.fraudes else None
    f = 2 * p * c / (p + c) if (p is not None and c is not None and p + c > 0) else None
    print(f"{r.regle:<16}{r.alertes:>8}{r.vp:>7}{r.fp_legit:>9}{r.fp_autre:>9}"
          f"{r.fraudes:>8}{r.manquees:>9}{pct(p):>10}{pct(c):>8}{pct(f):>8}")

# ---------- 2. Montant anormal : moyenne contre mediane, plusieurs seuils ----------
gold = spark.table("local.gold.moyenne_carte").select("carte_id", "moyenne_montant", "mediane_montant")
d = silver.join(gold, "carte_id")
fr_m = F.coalesce(F.col("fraude_injectee") == "montant_anormal", F.lit(False))
print("\nVARIANTES MONTANT ANORMAL (rejeu sur Silver avec la table Gold actuelle)")
print(f"{'reference':<18}{'seuil':>6}{'alertes':>9}{'VP':>7}{'precision':>11}{'rappel':>9}")
for ref in ("moyenne_montant", "mediane_montant"):
    for seuil in (8, 10, 12):
        a = F.col("montant") > seuil * F.col(ref)
        x = d.agg(F.sum(a.cast("int")).alias("na"), F.sum((a & fr_m).cast("int")).alias("vp"),
                  F.sum(fr_m.cast("int")).alias("nf")).first()
        na, vp, nf = x.na or 0, x.vp or 0, x.nf or 0
        print(f"{ref:<18}{seuil:>6}{na:>9}{vp:>7}{pct(vp / na if na else None):>11}"
              f"{pct(vp / nf if nf else None):>9}")

print("\nFRAUDES DE MONTANT MANQUEES PAR LA REGLE DEPLOYEE (10 plus proches du seuil)")
(d.filter(F.col("fraude_injectee") == "montant_anormal")
  .join(alertes.filter(F.col("regle") == "montant_anormal").select("tx_id")
        .withColumn("alerte", F.lit(1)), "tx_id", "left")
  .filter(F.col("alerte").isNull())
  .select("carte_id", "montant", "moyenne_montant", "mediane_montant",
          F.round(F.col("montant") / F.col("moyenne_montant"), 1).alias("x_moyenne"),
          F.round(F.col("montant") / F.col("mediane_montant"), 1).alias("x_mediane"))
  .orderBy("x_moyenne").show(10, False))

# ---------- 3. Rafale : variantes de fenetre et de seuil (meme semantique : toute la fenetre est signalee) ----------
def rafale(duree, pas, seuil):
    flagges = (silver.groupBy("carte_id", F.window("event_time", duree, pas))
               .agg(F.count("*").alias("nb"), F.collect_set("tx_id").alias("txs"))
               .filter(F.col("nb") > seuil)
               .select(F.explode("txs").alias("tx_id")).distinct()
               .withColumn("flag", F.lit(1)))
    j = silver.join(flagges, "tx_id", "left")
    fr = F.coalesce(F.col("fraude_injectee") == "rafale", F.lit(False))
    fl = F.col("flag").isNotNull()
    x = j.agg(F.sum(fl.cast("int")).alias("na"), F.sum((fl & fr).cast("int")).alias("vp"),
              F.sum(fr.cast("int")).alias("nf")).first()
    return x.na or 0, x.vp or 0, x.nf or 0

print("VARIANTES RAFALE (rejeu batch sur Silver)")
print(f"{'fenetre':<12}{'plus de':>8}{'alertes':>9}{'VP':>7}{'precision':>11}{'rappel':>9}")
for duree, pas, seuil in [("1 minute", "10 seconds", 5), ("1 minute", "10 seconds", 8),
                          ("10 seconds", "2 seconds", 5), ("10 seconds", "2 seconds", 3)]:
    na, vp, nf = rafale(duree, pas, seuil)
    print(f"{duree:<12}{seuil:>8}{na:>9}{vp:>7}{pct(vp / na if na else None):>11}"
          f"{pct(vp / nf if nf else None):>9}")
print("=" * 80)
