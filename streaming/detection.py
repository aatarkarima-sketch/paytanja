import os, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

BROKERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
SEUIL_MONTANT = 10        # montant > 10 x moyenne habituelle de la carte
SEUIL_RAFALE = 5          # plus de 5 transactions ...
FENETRE, GLISSEMENT = "1 minute", "10 seconds"   # ... en 1 minute
WATERMARK = "30 seconds"
REF_COL = os.environ.get("REF_COL", "moyenne_montant")  # ou mediane_montant
REFRESH_S = 60            # relecture de la table Gold toutes les 60 s

spark = (SparkSession.builder.appName("detection")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", "/warehouse")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bronze")
spark.sql("""
CREATE TABLE IF NOT EXISTS local.bronze.alertes (
  tx_id STRING, carte_id STRING, regle STRING, score DOUBLE,
  event_time TIMESTAMP, detecte_a TIMESTAMP
) USING iceberg
""")

# Le champ fraude_injectee est volontairement absent du schéma :
# les règles ne peuvent pas le lire.
SCHEMA_TX = StructType([
    StructField("tx_id", StringType()), StructField("carte_id", StringType()),
    StructField("montant", DoubleType()), StructField("ville", StringType()),
    StructField("commercant_id", StringType()),
    StructField("event_time", StringType()),
])

def transactions():
    return (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BROKERS)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 500)
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA_TX).alias("j"))
        .select("j.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .filter(F.col("tx_id").isNotNull()))

def publier(alertes):
    """alertes : tx_id, carte_id, regle, score, event_time -> topic alertes"""
    (alertes.withColumn("detecte_a", F.current_timestamp())
        .select(F.col("carte_id").alias("key"),
                F.to_json(F.struct("tx_id", "carte_id", "regle", "score",
                                   "event_time", "detecte_a")).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", BROKERS)
        .option("topic", "alertes")
        .option("kafka.acks", "all")
        .option("kafka.enable.idempotence", "true")
        .save())

# ---------- Règle 1 : montant anormal (jointure flux - table statique) ----------
_ref = {"df": None, "t": 0.0}

def moyennes(sess):
    """Relit la table Gold si elle date de plus de REFRESH_S secondes."""
    if _ref["df"] is None or time.time() - _ref["t"] > REFRESH_S:
        if _ref["df"] is not None:
            _ref["df"].unpersist()
        df = (sess.table("local.gold.moyenne_carte")
              .select("carte_id", F.col(REF_COL).alias("ref")).cache())
        df.count()
        _ref["df"], _ref["t"] = df, time.time()
    return _ref["df"]

def regle_montant(batch_df, batch_id):
    ref = moyennes(batch_df.sparkSession)
    a = (batch_df.join(F.broadcast(ref), "carte_id")
         .filter(F.col("montant") > SEUIL_MONTANT * F.col("ref"))
         .select("tx_id", "carte_id", F.lit("montant_anormal").alias("regle"),
                 F.lit(1.0).alias("score"), "event_time"))
    publier(a)

q_montant = (transactions().writeStream
    .foreachBatch(regle_montant)
    .option("checkpointLocation", "/checkpoints/det_montant")
    .trigger(processingTime="2 seconds").start())

# ---------- Règle 2 : rafale (fenêtre glissante, event time, watermark) ----------
rafale = (transactions()
    .withWatermark("event_time", WATERMARK)
    .groupBy("carte_id", F.window("event_time", FENETRE, GLISSEMENT))
    .agg(F.count("*").alias("nb"),
         F.collect_list(F.struct("tx_id", "event_time")).alias("txs")))

def regle_rafale(batch_df, batch_id):
    a = (batch_df.filter(F.col("nb") > SEUIL_RAFALE)
         .select("carte_id", F.explode("txs").alias("t"))
         .select("carte_id", F.col("t.tx_id").alias("tx_id"),
                 F.col("t.event_time").alias("event_time"))
         .dropDuplicates(["tx_id"])
         .withColumn("regle", F.lit("rafale"))
         .withColumn("score", F.lit(1.0))
         .select("tx_id", "carte_id", "regle", "score", "event_time"))
    publier(a)

q_rafale = (rafale.writeStream.outputMode("update")
    .foreachBatch(regle_rafale)
    .option("checkpointLocation", "/checkpoints/det_rafale")
    .trigger(processingTime="2 seconds").start())

# ---------- Historique des alertes : topic alertes -> Iceberg ----------
SCHEMA_AL = StructType([
    StructField("tx_id", StringType()), StructField("carte_id", StringType()),
    StructField("regle", StringType()), StructField("score", DoubleType()),
    StructField("event_time", StringType()), StructField("detecte_a", StringType()),
])

def vers_iceberg(batch_df, batch_id):
    w = Window.partitionBy("tx_id", "regle").orderBy("detecte_a")
    (batch_df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
        .createOrReplaceTempView("lot_alertes"))
    batch_df.sparkSession.sql("""
        MERGE INTO local.bronze.alertes t USING lot_alertes s
        ON t.tx_id = s.tx_id AND t.regle = s.regle
        WHEN NOT MATCHED THEN INSERT *""")

al = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BROKERS)
    .option("subscribe", "alertes")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
    .select(F.from_json(F.col("value").cast("string"), SCHEMA_AL).alias("j"))
    .select("j.*")
    .withColumn("event_time", F.to_timestamp("event_time"))
    .withColumn("detecte_a", F.to_timestamp("detecte_a"))
    .select("tx_id", "carte_id", "regle", "score", "event_time", "detecte_a"))

q_sink = (al.writeStream.foreachBatch(vers_iceberg)
    .option("checkpointLocation", "/checkpoints/alertes_sink")
    .trigger(processingTime="20 seconds").start())

from cassandra_sink import demarrer
q_cassandra = demarrer(transactions())

spark.streams.awaitAnyTermination()
