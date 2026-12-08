from pyspark.sql import SparkSession
spark = (SparkSession.builder
    .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local","org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type","hadoop")
    .config("spark.sql.catalog.local.warehouse","/warehouse").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sql("SELECT count(*) AS n, count(DISTINCT tx_id) AS distincts FROM local.bronze.transactions").show()
