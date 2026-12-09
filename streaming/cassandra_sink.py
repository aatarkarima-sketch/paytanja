import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

BROKERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
CASSANDRA_HOST = os.environ.get("CASSANDRA_HOST", "cassandra-1")
KEYSPACE, TABLE, GARDER = "paytanja", "transactions_par_carte", 20

SCHEMA_TX = StructType([
    StructField("tx_id", StringType()), StructField("carte_id", StringType()),
    StructField("montant", DoubleType()), StructField("ville", StringType()),
    StructField("commercant_id", StringType()), StructField("event_time", StringType()),
])

_etat = {}

def _connexion():
    """Une connexion par processus, créée au premier batch."""
    if "session" not in _etat:
        from cassandra import ConsistencyLevel
        from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
        from cassandra.io.asyncioreactor import AsyncioConnection
        profil = ExecutionProfile(consistency_level=ConsistencyLevel.LOCAL_QUORUM)
        cluster = Cluster([CASSANDRA_HOST], connection_class=AsyncioConnection,
                          execution_profiles={EXEC_PROFILE_DEFAULT: profil})
        s = cluster.connect(KEYSPACE)
        _etat.update(
            cluster=cluster, session=s,
            insert=s.prepare(f"INSERT INTO {TABLE} (carte_id, event_time, tx_id, montant, ville, commercant_id) VALUES (?, ?, ?, ?, ?, ?)"),
            lire=s.prepare(f"SELECT event_time FROM {TABLE} WHERE carte_id = ? LIMIT {GARDER + 1}"),
            purger=s.prepare(f"DELETE FROM {TABLE} WHERE carte_id = ? AND event_time <= ?"),
        )
    return _etat

def vers_cassandra(batch_df, batch_id):
    from cassandra.concurrent import execute_concurrent_with_args
    lignes = (batch_df.select("carte_id", "event_time", "tx_id", "montant", "ville", "commercant_id")
              .dropDuplicates(["tx_id"]).collect())
    if not lignes:
        return
    e = _connexion()
    s = e["session"]
    # 1. upsert : rejouer un batch réécrit les mêmes lignes (idempotent)
    execute_concurrent_with_args(
        s, e["insert"],
        [(r.carte_id, r.event_time, r.tx_id, r.montant, r.ville, r.commercant_id) for r in lignes],
        concurrency=32)
    # 2. purge : on ne garde que les 20 plus récentes des cartes touchées
    cartes = sorted({r.carte_id for r in lignes})
    res = execute_concurrent_with_args(s, e["lire"], [(c,) for c in cartes], concurrency=32)
    purges = []
    for c, (ok, rows) in zip(cartes, res):
        rows = list(rows)
        if len(rows) > GARDER:
            purges.append((c, rows[GARDER].event_time))
    if purges:
        execute_concurrent_with_args(s, e["purger"], purges, concurrency=32)

def demarrer(flux, checkpoint="/checkpoints/cassandra"):
    return (flux.writeStream.foreachBatch(vers_cassandra)
            .option("checkpointLocation", checkpoint)
            .trigger(processingTime="2 seconds").start())

if __name__ == "__main__":
    spark = (SparkSession.builder.appName("cassandra_sink")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    flux = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BROKERS)
            .option("subscribe", "transactions")
            .option("startingOffsets", "latest")
            .option("maxOffsetsPerTrigger", 500)
            .option("failOnDataLoss", "false").load()
            .select(F.from_json(F.col("value").cast("string"), SCHEMA_TX).alias("j"))
            .select("j.*")
            .withColumn("event_time", F.to_timestamp("event_time"))
            .filter(F.col("tx_id").isNotNull()))
    demarrer(flux).awaitTermination()
