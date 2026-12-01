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
