"""
Tareas 6 y 7 — Creación de la tabla y carga de datos en PostgreSQL.

Responsabilidades:
  - Crear la tabla ``sensor_readings`` si no existe, con una restricción UNIQUE
    sobre ``(source_file, source_line, sensor_id)`` que permite re-ejecuciones
    idempotentes incluso con datasets en formato ancho (varios sensores por línea CSV).
  - Cargar el CSV normalizado en PostgreSQL usando inserciones por lotes
    con semántica upsert (ON CONFLICT DO UPDATE) para tolerar re-ejecuciones
    del pipeline sin duplicar datos.

La columna ``raw_payload`` almacena el JSON original como JSONB para
permitir consultas sobre campos no normalizados sin perder información.
La columna ``air_quality`` es opcional (nullable) y contiene la lectura
de calidad de aire cuando el sensor la proporciona.

Artefactos generados:
  - artifacts/reports/table_creation.json
  - artifacts/reports/postgres_load.json
"""

import csv
import json
from pathlib import Path
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import Json, execute_values

from pipeline.config import LOGGER, POSTGRES_CONN_ID, REPORTS_DIR, TABLE_NAME
from pipeline.utils import json_dump, utc_now


def create_postgres_table() -> dict[str, Any]:
    """
    Tarea Airflow 6/9 — Crea la tabla de sensor readings en PostgreSQL.

    Usa ``CREATE TABLE IF NOT EXISTS`` para ser idempotente: si la tabla
    ya existe de una ejecución anterior no falla ni la elimina.

    Esquema de la tabla:
      - ``event_ts``:        Timestamp del evento con zona horaria (TIMESTAMPTZ).
      - ``sensor_id``:       Identificador del sensor / ubicación.
      - ``location``:        Nombre de la ubicación.
      - ``temperature_c``:   Temperatura en grados Celsius.
      - ``humidity_pct``:    Humedad relativa en porcentaje.
      - ``air_quality``:     Calidad del aire (CO2/VOC) en unidades del sensor (nullable).
      - ``temperature_band``: Clasificación cualitativa de temperatura.
      - ``humidity_band``:    Clasificación cualitativa de humedad.
      - ``source_file``:     Nombre del fichero CSV origen.
      - ``source_line``:     Número de línea en el CSV original.
      - ``published_at``:    Timestamp de publicación en Kafka.
      - ``raw_payload``:     Payload JSON original almacenado como JSONB.
      - ``loaded_at``:       Timestamp de carga en PostgreSQL (default NOW()).

    La restricción UNIQUE es sobre ``(source_file, source_line, sensor_id)``
    porque los CSVs en formato ancho generan múltiples filas por línea fuente
    (una por ubicación), por lo que source_line solo no es suficiente para
    identificar unívocamente cada lectura.

    Returns:
        Diccionario con el nombre de la tabla y el timestamp de creación.
    """
    LOGGER.info("[6/9] crear_tabla | Creando tabla '%s' en PostgreSQL si no existe", TABLE_NAME)
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            id BIGSERIAL PRIMARY KEY,
            event_ts TIMESTAMPTZ NOT NULL,
            sensor_id TEXT NOT NULL,
            location TEXT NOT NULL,
            temperature_c DOUBLE PRECISION NOT NULL,
            humidity_pct DOUBLE PRECISION NOT NULL,
            air_quality DOUBLE PRECISION,
            temperature_band TEXT NOT NULL,
            humidity_band TEXT NOT NULL,
            source_file TEXT NOT NULL,
            source_line INTEGER NOT NULL,
            published_at TIMESTAMPTZ NOT NULL,
            raw_payload JSONB NOT NULL,
            loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (source_file, source_line, sensor_id)
        );
        """
    )

    LOGGER.info("[6/9] crear_tabla | Tabla '%s' lista", TABLE_NAME)
    result = {
        "table_name": TABLE_NAME,
        "created_at": utc_now().isoformat(),
    }
    json_dump(result, REPORTS_DIR / "table_creation.json")
    return result


def load_normalized_csv_to_postgres(ti=None) -> dict[str, Any]:
    """
    Tarea Airflow 7/9 — Carga el CSV normalizado en PostgreSQL.

    Lee el CSV producido por la tarea de normalización y lo inserta en la
    tabla usando ``execute_values`` con lotes de 500 filas para eficiencia.

    La cláusula ``ON CONFLICT DO UPDATE`` garantiza que re-ejecuciones del
    pipeline actualicen los registros existentes en lugar de fallar por
    la restricción UNIQUE ``(source_file, source_line, sensor_id)``.

    La columna ``air_quality`` se trata como nullable: si la cadena está
    vacía o es ``None`` se inserta NULL en PostgreSQL.

    Returns:
        Diccionario con el número de filas insertadas/actualizadas y el timestamp.
    """
    normalization_result = ti.xcom_pull(task_ids="transformar_normalizar_datos")
    csv_path = Path(normalization_result["normalized_csv_path"])
    LOGGER.info(
        "[7/9] cargar_postgres | Cargando datos desde %s en tabla '%s'",
        csv_path.name, TABLE_NAME,
    )

    rows = []
    with csv_path.open("r", encoding="utf-8", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        for row in reader:
            air_raw = row.get("air_quality", "")
            air_quality = float(air_raw) if air_raw not in ("", "None", None) else None
            rows.append(
                (
                    row["event_ts"],
                    row["sensor_id"],
                    row["location"],
                    float(row["temperature_c"]),
                    float(row["humidity_pct"]),
                    air_quality,
                    row["temperature_band"],
                    row["humidity_band"],
                    row["source_file"],
                    int(row["source_line"]),
                    row["published_at"],
                    Json(json.loads(row["raw_payload"])),
                )
            )

    if not rows:
        raise ValueError("No hay filas normalizadas para cargar en PostgreSQL.")

    LOGGER.info(
        "[7/9] cargar_postgres | %d filas preparadas para insercion (batch_size=500)",
        len(rows),
    )

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    connection = hook.get_conn()
    inserted_rows = 0
    try:
        with connection:
            with connection.cursor() as cursor:
                execute_values(
                    cursor,
                    f"""
                    INSERT INTO {TABLE_NAME} (
                        event_ts,
                        sensor_id,
                        location,
                        temperature_c,
                        humidity_pct,
                        air_quality,
                        temperature_band,
                        humidity_band,
                        source_file,
                        source_line,
                        published_at,
                        raw_payload
                    )
                    VALUES %s
                    ON CONFLICT (source_file, source_line, sensor_id) DO UPDATE SET
                        event_ts = EXCLUDED.event_ts,
                        location = EXCLUDED.location,
                        temperature_c = EXCLUDED.temperature_c,
                        humidity_pct = EXCLUDED.humidity_pct,
                        air_quality = EXCLUDED.air_quality,
                        temperature_band = EXCLUDED.temperature_band,
                        humidity_band = EXCLUDED.humidity_band,
                        published_at = EXCLUDED.published_at,
                        raw_payload = EXCLUDED.raw_payload
                    """,
                    rows,
                    page_size=500,
                )
                inserted_rows = len(rows)
    finally:
        connection.close()

    LOGGER.info(
        "[7/9] cargar_postgres | %d filas insertadas/actualizadas en '%s'",
        inserted_rows, TABLE_NAME,
    )
    result = {
        "loaded_rows": inserted_rows,
        "table_name": TABLE_NAME,
        "loaded_at": utc_now().isoformat(),
    }
    json_dump(result, REPORTS_DIR / "postgres_load.json")
    return result
