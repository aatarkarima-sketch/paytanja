from datetime import datetime
import docker
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

PKG = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"

def spark_submit(script, jour):
    """Lance un job Spark dans le conteneur 'spark'."""
    client = docker.from_env()
    cmd = ["/opt/spark/bin/spark-submit", "--master", "local[1]",
           "--packages", PKG, f"/app/batch/{script}", jour]
    code, sortie = client.containers.get("spark").exec_run(cmd)
    texte = sortie.decode("utf-8", errors="replace")
    print(texte[-4000:])
    if code != 0:
        raise AirflowFailException(f"{script} a échoué (code {code})")

with DAG(
    dag_id="paytanja_daily",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 0},
    tags=["paytanja"],
) as dag:
    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver", python_callable=spark_submit,
        op_args=["bronze_to_silver.py", "{{ ds }}"])
    controle_qualite = PythonOperator(
        task_id="controle_qualite", python_callable=spark_submit,
        op_args=["quality_check.py", "{{ ds }}"])
    silver_to_gold = PythonOperator(
        task_id="silver_to_gold", python_callable=spark_submit,
        op_args=["silver_to_gold.py", "{{ ds }}"])

    bronze_to_silver >> controle_qualite >> silver_to_gold
