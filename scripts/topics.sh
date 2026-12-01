#!/usr/bin/env bash
set -e
KT="docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092"

$KT --create --if-not-exists --topic transactions \
    --partitions 6 --replication-factor 3 --config min.insync.replicas=2
$KT --create --if-not-exists --topic alertes \
    --partitions 3 --replication-factor 3 --config min.insync.replicas=2

$KT --describe --topic transactions
