from common import get_spark
spark = get_spark("show")
spark.sql("""SELECT jour, count(*) AS n, count(DISTINCT tx_id) AS distincts
             FROM local.silver.transactions GROUP BY jour ORDER BY jour""").show()
spark.sql("SELECT * FROM local.gold.kpi_jour_ville ORDER BY jour, ville").show(50, False)
spark.sql("SELECT * FROM local.gold.moyenne_carte ORDER BY carte_id LIMIT 5").show(5, False)
