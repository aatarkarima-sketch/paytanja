up:
	docker compose --profile kafka up -d
	sleep 20
	bash scripts/topics.sh

down:
	docker compose --profile kafka down

produce:
	.venv/bin/python producteur/producteur.py

consume:
	docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic transactions --property print.key=true --max-messages 10

SPARK_PKGS=org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0

spark-up:
	docker compose --profile spark up -d spark


check:
	docker exec spark /opt/spark/bin/spark-submit --master local[1] --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 /app/streaming/check.py

clean:
	docker run --rm -v "$$(pwd)":/work alpine sh -c "rm -rf /work/warehouse/* /work/checkpoints/*"

bronze-stop:
	docker restart spark

airflow-up:
	docker compose --profile airflow up -d --build airflow

airflow-pwd:
	docker exec airflow cat /opt/airflow/standalone_admin_password.txt

airflow-test:
	docker exec airflow airflow dags test paytanja_daily $(JOUR)

gold-show:
	docker exec spark /opt/spark/bin/spark-submit --master local[1] --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 /app/batch/show.py

REF_COL ?= moyenne_montant

alertes:
	docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic alertes --property print.key=true --from-beginning --max-messages 10

alertes-stats:
	docker exec spark /opt/spark/bin/spark-submit --master local[1] --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 /app/batch/alertes_stats.py "$(DEPUIS)"

spark-stop:
	docker restart spark

DEPUIS ?= 1970-01-01 00:00:00

bronze:
	@for i in 1 2 3 4 5; do \
	  docker exec spark /opt/spark/bin/spark-submit --master local[2] --packages $(SPARK_PKGS) /app/streaming/bronze.py; rc=$$?; \
	  if [ $$rc -eq 0 ] || [ $$rc -ge 128 ]; then break; fi; \
	  echo ">>> arret anormal (code $$rc, essai $$i/5), relance dans 5 s"; docker restart spark >/dev/null; sleep 5; \
	done

detection:
	@for i in 1 2 3 4 5 6; do \
	  docker exec -e REF_COL=$(REF_COL) spark /opt/spark/bin/spark-submit --master local[3] --driver-memory 1200m --packages $(SPARK_PKGS) /app/streaming/detection.py; rc=$$?; \
	  if [ $$rc -eq 0 ] || [ $$rc -ge 128 ]; then break; fi; \
	  echo ">>> arret anormal (code $$rc, essai $$i/6), relance dans 5 s"; docker restart spark >/dev/null; sleep 5; \
	done
