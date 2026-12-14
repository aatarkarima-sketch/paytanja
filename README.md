# PayTanja : détection de fraude en temps réel

Mini-projet Big Data (Kafka, Spark Structured Streaming, Iceberg, Airflow, Cassandra).
Etudiante : **AATAR KARIMA**

## 1\. Objectif

Détecter en temps réel (alerte moins de 5 s après la transaction) deux types de paiements suspects :

* **montant anormal** : montant supérieur à 10 fois la moyenne habituelle de la carte ;
* **rafale** : plus de 5 transactions d'une même carte en 1 minute.

Le projet inclut aussi un historique en couches (Bronze, Silver, Gold) et une évaluation précision/rappel.

## 2\. Architecture

```mermaid
flowchart LR
  P\[Producteur Python] -->|transactions| K\[(Kafka 3 brokers)]
  K --> B\[Spark: bronze.py]
  B --> IB\[(Iceberg Bronze)]
  K --> D\[Spark: detection.py]
  G\[(Iceberg Gold: moyenne\_carte)] --> D
  D -->|alertes| K2\[(Kafka: alertes)]
  K2 --> D2\[copie vers Iceberg]
  D2 --> IA\[(Bronze alertes)]
  K --> C\[Spark: cassandra\_sink.py]
  C --> CA\[(Cassandra: 20 dernières tx par carte)]
  IB --> AF\[Airflow paytanja\_daily]
  AF --> S\[(Silver)]
  S --> G
  IA --> G
```

|Composant|Rôle|Fichier|
|-|-|-|
|Producteur|25 tx/s, 500 cartes, 6 villes, 100 commerçants, fraudes injectées|`producteur/producteur.py`|
|Kafka|topics `transactions` (6 partitions) et `alertes` (3), RF 3|`docker-compose.yml`, `scripts/topics.sh`|
|Bronze|Kafka vers Iceberg, `foreachBatch` + `MERGE` sur `tx\_id`|`streaming/bronze.py`|
|Détection|règles montant et rafale, alertes dans Kafka puis Iceberg|`streaming/detection.py`|
|Batch|Bronze, Silver, contrôle qualité, Gold|`batch/`, `airflow/dags/paytanja\_daily.py`|
|Cassandra|20 dernières transactions par carte|`cassandra/schema.cql`, `streaming/cassandra\_sink.py`|
|Évaluation|précision, rappel, variantes de règles|`evaluation/precision\_rappel.py`|

## 3\. Installation et lancement

Prérequis : Docker Desktop (WSL2 sous Windows, 6 Go alloués), Python 3.10+, `make`.

```bash
python3 -m venv .venv \&\& source .venv/bin/activate \&\& pip install confluent-kafka
make up            # 3 brokers Kafka + création des topics
make spark-up      # conteneur Spark
make produce       # terminal 1 : producteur
make bronze        # terminal 2 : Kafka vers Iceberg Bronze
```

Sur 8 Go, ne lancer que ce qui sert à l'étape en cours.

|Commande|Effet|
|-|-|
|`make detection`|règles streaming, alertes dans Kafka et `bronze.alertes`|
|`make alertes` / `make consume`|lire les topics `alertes` / `transactions`|
|`make alertes-stats DEPUIS="AAAA-MM-JJ HH:MM:SS"`|nombre d'alertes et latence|
|`make airflow-up`, `make airflow-pwd`|Airflow sur http://localhost:8080 (admin)|
|`make airflow-test JOUR=AAAA-MM-JJ`|exécuter le DAG pour un jour|
|`make gold-show`|afficher Silver et Gold|
|`make cassandra-up`, `make cassandra-sink`, `make cassandra-query CARTE=C0042`|partie Cassandra|
|`make eval-fenetre MIN=15`, `make evaluer`|fenêtre de mesure puis précision/rappel|
|`make spark-stop`|redémarre Spark (arrêt propre d'un job)|
|`make detection-reset`|supprime les checkpoints de détection|

Attention : `make clean` supprime `warehouse/`, donc aussi la table Gold `moyenne\_carte` dont dépend la règle « montant anormal ». Il faut relancer le DAG ensuite.

## 4\. Choix techniques

**Kafka**

* Clé = `carte\_id` : toutes les transactions d'une carte vont dans la même partition, donc l'ordre est garanti par carte (indispensable pour la rafale).
* 6 partitions : parallélisme pour Spark sans excès sur un portable.
* RF 3, `min.insync.replicas=2`, `acks=all` et idempotence : la perte d'un broker ne perd aucune donnée ; avec deux brokers arrêtés, les écritures sont refusées (cohérence préférée à la disponibilité).
* `fraude\_injectee` n'est jamais lu par les règles : il est absent du schéma de `detection.py`. Il ne sert qu'à l'évaluation.

**Bronze (Iceberg)**

* `foreachBatch` + `MERGE INTO ... WHEN NOT MATCHED` sur `tx\_id` : lecture at-least-once (checkpoint) et écriture idempotente, soit un effet exactly-once.

**Batch Airflow** (`paytanja\_daily`) : `bronze\_to\_silver` puis `controle\_qualite` (bloquant) puis `silver\_to\_gold`.

* Silver : dédoublonné, partitionné par jour.
* Contrôle : jour non vide, pas de doublon de `tx\_id`, clés non nulles, montants strictement positifs, champs obligatoires présents.
* Gold : `kpi\_jour\_ville` (transactions, montant, alertes par règle) et `moyenne\_carte` (moyenne et médiane par carte).
* Idempotence : `overwritePartitions` sur `jour` ; `moyenne\_carte` est recréée à chaque exécution.

**Détection streaming**

* Montant anormal : jointure flux–table statique avec `gold.moyenne\_carte`, relue toutes les 60 s ; règle sans état.
* Rafale : fenêtre glissante 1 min / 10 s en event time, watermark 30 s, mode `update`.
* Alertes publiées avec `acks=all` et idempotence, puis copiées dans `bronze.alertes` (MERGE sur `(tx\_id, regle)`).

**Cassandra** : une table par requête, `PRIMARY KEY ((carte\_id), event\_time, tx\_id)` avec `CLUSTERING ORDER BY (event\_time DESC)`. Lecture `LIMIT 20` sans `ALLOW FILTERING`. Écriture par upsert (idempotente) puis purge au-delà de la 20e ligne. Un seul nœud, keyspace `{'dc\_tanger': 1}`, niveau `LOCAL\_QUORUM`.
En production : RF 3 par datacenter, lecture et écriture en `LOCAL\_QUORUM` (2 + 2 > 3 : lecture toujours à jour, un nœud peut tomber). Ici `gc\_grace\_seconds = 3600` n'est acceptable que parce qu'il n'y a qu'un nœud.
Le sink Cassandra est validé séparément (`make cassandra-sink`) ; il n'est plus branché dans `detection.py` pour tenir en mémoire.

## 5\. Résultats et tests

|Mesure|Résultat|
|-|-|
|Débit du producteur|environ 29 tx/s (minimum exigé : 20)|
|Tolérance aux pannes Kafka|arrêt d'un broker : le producteur continue sans erreur d'envoi|
|Redémarrage Bronze|arrêt 30 s pendant la production : 38 850 puis 51 476 lignes, `n = distincts` (ni perte, ni doublon)|
|Idempotence du DAG|deux exécutions du même jour : mêmes résultats (Silver 57 713 lignes, mêmes KPI)|
|Contrôle qualité bloquant|jour sans donnée : `controle\_qualite` échoue, `silver\_to\_gold` non exécuté, Gold inchangé|
|Latence p95 (régime établi)|montant anormal 2,04 s, rafale 2,10 s (objectif 5 s)|
|Démarrage à froid|maximum 6,07 s au premier micro-batch|

La latence est `detecte\_a - event\_time` de la transaction qui déclenche la règle. Une mesure naïve par transaction donne 50 s pour la rafale, car l'alerte signale rétroactivement toute la fenêtre d'une minute.

### Évaluation (fenêtre de 15 min, 22 473 transactions : 181 fraudes de montant, 1 663 de rafale)

|Règle|Alertes|Précision|Rappel|F1|
|-|-|-|-|-|
|Montant anormal (moyenne, x10)|167|100 %|92,3 %|96,0 %|
|Rafale (> 5 en 1 min)|9 589|17,3 %|100 %|29,6 %|

Variantes rejouées en batch sur Silver :

|Variante|Précision|Rappel|
|-|-|-|
|Montant, référence médiane, x10|100 %|100 %|
|Rafale, fenêtre 1 min, plus de 8|53,2 %|99,5 %|
|Rafale, fenêtre 10 s, plus de 5|90,2 %|100 %|

## 6\. Analyse critique

* **Montant anormal** : précision parfaite, car les montants légitimes restent sous 2 fois la moyenne de la carte alors que le seuil est à 10 fois. Les 14 fraudes manquées viennent d'une moyenne contaminée par les fraudes elles-mêmes (exemple : C0276 vaut 7,2 fois sa moyenne mais 12,1 fois sa médiane). Avec la médiane, le rappel passe à 100 %.
* **Rafale** : règle trop sensible pour ce trafic. Avec 25 tx/s sur 500 cartes, une carte reçoit environ 3 transactions par minute ; dépasser 5 arrive souvent par hasard (loi de Poisson), et toute la fenêtre est signalée. Une fenêtre de 10 s relève la précision à 90 % sans perdre de rappel.
* **Biais** : fraudes synthétiques faciles à séparer (12 à 20 fois la moyenne, rafales régulières). Les chiffres sont optimistes par rapport à de vraies fraudes.
* **Bug Spark 4.1** : au redémarrage d'un job arrêté en plein micro-batch, `KafkaMicroBatchStream.metrics()` lève un `NullPointerException` (régression SPARK-54027). Contournement : relance automatique dans le Makefile ; l'écriture idempotente empêche tout doublon. Les alertes de la période d'arrêt peuvent ne pas être évaluées.
* **Autres limites** : alertes at-least-once (dédoublonnées dans `bronze.alertes`), Ctrl+C sur `docker exec` ne tue pas le job (d'où `make spark-stop`), pas de volumes Kafka (`make down` efface les topics).
* **Améliorations** : seuil adaptatif par carte (médiane et écart absolu médian), ne signaler que la transaction qui franchit le seuil, score gradué, combinaison des règles.

## 7\. Arborescence

```
paytanja/
├── docker-compose.yml  Makefile  README.md
├── producteur/producteur.py
├── streaming/   bronze.py  detection.py  cassandra\_sink.py  check.py
├── batch/       common.py  bronze\_to\_silver.py  quality\_check.py  silver\_to\_gold.py  show.py  alertes\_stats.py
├── airflow/     Dockerfile  dags/paytanja\_daily.py
├── cassandra/schema.cql
├── evaluation/precision\_rappel.py  resultats.txt
├── scripts/topics.sh
└── docs/
```

