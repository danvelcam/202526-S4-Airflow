"""
Tarea 2 — Publicación de mensajes en Kafka y registro del conector HDFS.

Responsabilidades:
  - Crear el topic Kafka si no existe (con reintentos para tolerancia a arranques lentos).
  - Registrar o actualizar el conector Kafka Connect → HDFS Sink.
  - Publicar cada fila del CSV como un mensaje JSON en el topic.

Artefacto generado: artifacts/reports/kafka_publication.json
"""

import json
import time
from pathlib import Path
from typing import Any

import requests
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from pipeline.config import (
    BOOTSTRAP_RETRIES,
    BOOTSTRAP_SLEEP_SECONDS,
    CONNECT_URL,
    CONNECTOR_NAME,
    CONNECTOR_TEMPLATE_PATH,
    HDFS_TOPICS_DIR,
    HDFS_URI,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    LOGGER,
    REPORTS_DIR,
)
from pipeline.hdfs_ops import cleanup_hdfs_topic_dir
from pipeline.ingest import _iter_csv_messages
from pipeline.utils import json_dump, utc_now


def _load_connector_document() -> dict[str, Any]:
    """
    Carga la plantilla JSON del conector HDFS Sink y sustituye las variables
    de entorno marcadas con la sintaxis ``${VARIABLE}``.

    Returns:
        Diccionario listo para enviar a la API REST de Kafka Connect.
    """
    template = CONNECTOR_TEMPLATE_PATH.read_text(encoding="utf-8")
    replacements = {
        "PIPELINE_CONNECTOR_NAME": CONNECTOR_NAME,
        "PIPELINE_KAFKA_TOPIC": KAFKA_TOPIC,
        "PIPELINE_HDFS_URI": HDFS_URI,
        "PIPELINE_HDFS_TOPICS_DIR": HDFS_TOPICS_DIR,
    }
    for key, value in replacements.items():
        template = template.replace(f"${{{key}}}", value)
    return json.loads(template)


def _ensure_kafka_topic() -> None:
    """
    Borra (si existe) y recrea el topic Kafka para garantizar un arranque limpio.

    Borrar el topic elimina todos los mensajes de ejecuciones anteriores, lo
    que evita que el conector HDFS procese datos duplicados al reiniciarse y
    que el batch de PostgreSQL falle por ``CardinalityViolation``.

    Reintenta hasta ``BOOTSTRAP_RETRIES`` veces para tolerar que el broker
    tarde en arrancar.

    Raises:
        RuntimeError: Si no se consigue conectar al broker tras todos los reintentos.
    """
    last_error = None

    for attempt in range(1, BOOTSTRAP_RETRIES + 1):
        admin_client = None
        try:
            admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
            existing_topics = admin_client.list_topics()
            if KAFKA_TOPIC in existing_topics:
                LOGGER.info(
                    "[2/9] kafka_setup | Topic '%s' existe, borrando para arranque limpio...",
                    KAFKA_TOPIC,
                )
                admin_client.delete_topics([KAFKA_TOPIC], timeout_ms=15000)
                # Esperar a que la eliminación se propague en el broker (asíncrona)
                for _ in range(10):
                    time.sleep(2)
                    if KAFKA_TOPIC not in admin_client.list_topics():
                        break
                else:
                    LOGGER.warning(
                        "[2/9] kafka_setup | El topic '%s' sigue listado tras 20s; continuando...",
                        KAFKA_TOPIC,
                    )
            admin_client.create_topics(
                [NewTopic(name=KAFKA_TOPIC, num_partitions=1, replication_factor=1)],
                validate_only=False,
            )
            LOGGER.info("[2/9] kafka_setup | Topic '%s' creado.", KAFKA_TOPIC)
            return
        except TopicAlreadyExistsError:
            LOGGER.info("[2/9] kafka_setup | Topic '%s' ya existia tras recreacion.", KAFKA_TOPIC)
            return
        except Exception as exc:
            last_error = exc
            LOGGER.warning(
                "[2/9] kafka_setup | Kafka aun no esta listo (intento %s/%s): %s",
                attempt, BOOTSTRAP_RETRIES, exc,
            )
            time.sleep(BOOTSTRAP_SLEEP_SECONDS)
        finally:
            if admin_client is not None:
                admin_client.close()

    raise RuntimeError(f"No se pudo crear o validar el topic Kafka: {last_error}")


def _stop_hdfs_connector() -> None:
    """
    Para y elimina el conector HDFS Sink si existe.

    Debe llamarse ANTES de limpiar HDFS y el topic para que el conector no
    escriba ficheros nuevos mientras se limpia el directorio.
    """
    connector_name = _load_connector_document()["name"]
    for attempt in range(1, BOOTSTRAP_RETRIES + 1):
        try:
            existing = requests.get(
                f"{CONNECT_URL}/connectors/{connector_name}", timeout=10
            )
            if existing.status_code == 404:
                LOGGER.info(
                    "[2/9] kafka_setup | Conector '%s' no existe (arranque limpio).", connector_name
                )
                return
            existing.raise_for_status()
            LOGGER.info(
                "[2/9] kafka_setup | Eliminando conector '%s' para resetear offsets...",
                connector_name,
            )
            requests.delete(
                f"{CONNECT_URL}/connectors/{connector_name}", timeout=15
            ).raise_for_status()
            time.sleep(3)
            return
        except Exception as exc:
            LOGGER.warning(
                "[2/9] kafka_setup | Kafka Connect aun no esta listo (intento %s/%s): %s",
                attempt, BOOTSTRAP_RETRIES, exc,
            )
            time.sleep(BOOTSTRAP_SLEEP_SECONDS)

    LOGGER.warning(
        "[2/9] kafka_setup | No se pudo detener el conector '%s' tras %d intentos. "
        "El conector puede seguir escribiendo en HDFS.",
        _load_connector_document()["name"], BOOTSTRAP_RETRIES,
    )


def _start_hdfs_connector() -> None:
    """
    Registra el conector HDFS Sink desde cero (POST).

    Debe llamarse DESPUÉS de limpiar HDFS y recrear el topic, para que el
    conector arranque con estado completamente limpio.

    Raises:
        RuntimeError: Si no se puede crear el conector tras todos los reintentos.
    """
    connector_document = _load_connector_document()
    connector_name = connector_document["name"]
    last_error = None

    for attempt in range(1, BOOTSTRAP_RETRIES + 1):
        try:
            response = requests.post(
                f"{CONNECT_URL}/connectors",
                json=connector_document,
                timeout=15,
            )
            response.raise_for_status()
            LOGGER.info(
                "[2/9] kafka_setup | Conector '%s' registrado correctamente", connector_name
            )
            return
        except Exception as exc:
            last_error = exc
            LOGGER.warning(
                "[2/9] kafka_setup | Error al crear conector (intento %s/%s): %s",
                attempt, BOOTSTRAP_RETRIES, exc,
            )
            time.sleep(BOOTSTRAP_SLEEP_SECONDS)

    raise RuntimeError(f"No se pudo registrar el conector HDFS: {last_error}")


def publish_csv_to_kafka(ti=None) -> dict[str, Any]:
    """
    Tarea Airflow 2/9 — Publica el CSV en Kafka y registra el conector HDFS.

    1. Crea el topic si no existe.
    2. Registra/actualiza el conector Kafka Connect → HDFS Sink.
    3. Publica cada fila del CSV como un mensaje JSON con clave compuesta
       por ``source_file:source_line`` para garantizar el orden y la trazabilidad.

    Se registra el progreso cada 5 mensajes para facilitar el diagnóstico
    de pipelines con datasets grandes.

    Returns:
        Diccionario con el topic, número de mensajes publicados y último offset.
    """
    source_profile = ti.xcom_pull(task_ids="leer_csv")
    csv_path = Path(source_profile["csv_path"])
    LOGGER.info(
        "[2/9] publicar_kafka | Iniciando publicacion de '%s' en topic '%s'",
        csv_path.name, KAFKA_TOPIC,
    )

    # Secuencia de arranque limpio (orden crítico):
    # 1. Parar el conector PRIMERO para que no escriba en HDFS mientras limpiamos.
    # 2. Limpiar HDFS con el conector parado (sin riesgo de escrituras concurrentes).
    # 3. Recrear el topic para eliminar mensajes acumulados de ejecuciones anteriores.
    # 4. Arrancar el conector NUEVO con estado de offsets limpio.
    # 5. Publicar los mensajes del CSV (el conector los consumirá en orden).
    topic_hdfs_path = f"{HDFS_TOPICS_DIR}/{KAFKA_TOPIC}"
    _stop_hdfs_connector()
    cleanup_hdfs_topic_dir(topic_hdfs_path)
    _ensure_kafka_topic()
    _start_hdfs_connector()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    LOGGER.info("[2/9] publicar_kafka | Productor Kafka conectado a %s", KAFKA_BOOTSTRAP_SERVERS)

    published_rows = 0
    last_offset = None
    for message in _iter_csv_messages(csv_path):
        key = f"{message['source_file']}:{message['source_line']}"
        metadata = producer.send(KAFKA_TOPIC, key=key, value=message).get(timeout=30)
        published_rows += 1
        last_offset = metadata.offset
        if published_rows % 500 == 0:
            LOGGER.info(
                "[2/9] publicar_kafka | Progreso: %d mensajes publicados (offset actual: %d)",
                published_rows, last_offset,
            )

    producer.flush()
    producer.close()

    if published_rows == 0:
        raise ValueError("El CSV no produjo mensajes validos para Kafka.")

    LOGGER.info(
        "[2/9] publicar_kafka | Completado: %d mensajes publicados | ultimo offset: %d",
        published_rows, last_offset,
    )

    publication = {
        "topic": KAFKA_TOPIC,
        "rows_published": published_rows,
        "last_offset": last_offset,
        "connector_name": CONNECTOR_NAME,
        "published_at": utc_now().isoformat(),
    }

    json_dump(publication, REPORTS_DIR / "kafka_publication.json")
    return publication
