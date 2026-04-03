from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from pipeline.analytics import run_analytics_queries
from pipeline.hdfs_ops import verify_hdfs_files, wait_for_hdfs_sink
from pipeline.ingest import profile_input_csv
from pipeline.kafka_ops import publish_csv_to_kafka
from pipeline.normalize import normalize_hdfs_payloads
from pipeline.postgres_ops import create_postgres_table, load_normalized_csv_to_postgres
from pipeline.results import persist_pipeline_results


with DAG(
    dag_id="sensor_ingestion_pipeline",
    start_date=datetime(2026, 4, 1),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["entrega", "kafka", "hdfs", "postgres"],
) as dag:
    leer_csv = PythonOperator(
        task_id="leer_csv",
        python_callable=profile_input_csv,
    )

    publicar_mensajes_kafka = PythonOperator(
        task_id="publicar_mensajes_kafka",
        python_callable=publish_csv_to_kafka,
    )

    esperar_hdfs = PythonOperator(
        task_id="esperar_escritura_hdfs",
        python_callable=wait_for_hdfs_sink,
    )

    verificar_hdfs = PythonOperator(
        task_id="verificar_archivos_hdfs",
        python_callable=verify_hdfs_files,
    )

    transformar_normalizar = PythonOperator(
        task_id="transformar_normalizar_datos",
        python_callable=normalize_hdfs_payloads,
    )

    crear_tabla = PythonOperator(
        task_id="crear_tabla_postgres",
        python_callable=create_postgres_table,
    )

    cargar_postgres = PythonOperator(
        task_id="cargar_datos_postgres",
        python_callable=load_normalized_csv_to_postgres,
    )

    ejecutar_consultas = PythonOperator(
        task_id="ejecutar_consultas_analiticas",
        python_callable=run_analytics_queries,
    )

    guardar_resultados = PythonOperator(
        task_id="guardar_logs_resultados",
        python_callable=persist_pipeline_results,
    )

    (
        leer_csv
        >> publicar_mensajes_kafka
        >> esperar_hdfs
        >> verificar_hdfs
        >> transformar_normalizar
        >> crear_tabla
        >> cargar_postgres
        >> ejecutar_consultas
        >> guardar_resultados
    )
