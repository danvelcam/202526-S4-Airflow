"""
Tarea 5 — Transformación y normalización de los registros HDFS.

Responsabilidades:
  - Leer los ficheros JSON Line almacenados en HDFS por Kafka Connect.
  - Aplanar la estructura ``{payload: {...}, source_file, source_line}`` de cada mensaje.
  - Detectar automáticamente si el CSV estaba en formato ancho (wide) o largo (long):
      * Formato ancho: una fila por timestamp, múltiples sensores como columnas
        (p.ej. temperature_salon, humidity_salon, temperature_chambre, ...).
        Se pivota a formato largo mediante melt antes de continuar.
      * Formato largo: una fila por lectura de sensor, con columnas sensor_id/location.
        Se procesa con la lógica de detección de columnas estándar.
  - Convertir y validar tipos: timestamps UTC, numéricos con coerción de errores.
  - Incorporar calidad de aire (air_quality) si el dataset la incluye.
  - Categorizar lecturas en bandas de temperatura y humedad.
  - Eliminar filas con valores esenciales nulos y registrar el número descartado.
  - Exportar el CSV normalizado listo para cargar en PostgreSQL.

Artefactos generados:
  artifacts/normalized/sensor_readings_normalized.csv
  artifacts/reports/normalization_report.json
"""

import json
import re
from typing import Any, Optional

import pandas as pd

from pipeline.config import (
    HUMIDITY_CANDIDATES,
    LOCATION_CANDIDATES,
    LOGGER,
    NORMALIZED_DIR,
    REPORTS_DIR,
    SENSOR_CANDIDATES,
    TEMPERATURE_CANDIDATES,
    TIMESTAMP_CANDIDATES,
)
from pipeline.hdfs_ops import load_hdfs_records
from pipeline.utils import json_dump, normalize_header, utc_now


def _pick_column(columns: list[str], candidates: tuple[str, ...]) -> Optional[str]:
    """
    Selecciona la primera columna de *columns* que aparezca en *candidates*.

    Devuelve ``None`` si ningún candidato está presente, lo que permite
    al llamador aplicar estrategias de fallback.
    """
    for candidate in candidates:
        if candidate in columns:
            return candidate
    return None


def _temperature_band(value: float) -> str:
    """
    Clasifica una temperatura en una banda cualitativa.

    Rangos:
      - ``cold``:  < 10 °C
      - ``mild``:  10–24 °C
      - ``warm``:  24–30 °C
      - ``hot``:   > 30 °C
    """
    if value < 10:
        return "cold"
    if value < 24:
        return "mild"
    if value < 30:
        return "warm"
    return "hot"


def _humidity_band(value: float) -> str:
    """
    Clasifica un porcentaje de humedad en una banda cualitativa.

    Rangos:
      - ``dry``:          < 30 %
      - ``comfortable``:  30–60 %
      - ``humid``:        > 60 %
    """
    if value < 30:
        return "dry"
    if value <= 60:
        return "comfortable"
    return "humid"


def _detect_wide_format(columns: list[str]) -> list[str]:
    """
    Detecta si el DataFrame está en formato ancho (wide).

    Un CSV está en formato ancho cuando tiene múltiples columnas de temperatura
    siguiendo el patrón ``temperature_{ubicacion}``. Devuelve la lista de
    ubicaciones detectadas si hay más de una; lista vacía en caso contrario.

    Ejemplo de columnas wide:
      temperature_salon, humidity_salon, air_salon,
      temperature_chambre, humidity_chambre, air_chambre, ...
    """
    locations = [
        re.sub(r"^temperature_", "", col)
        for col in columns
        if re.match(r"^temperature_\w+", col)
    ]
    return locations if len(locations) > 1 else []


def _melt_wide_to_long(
    frame: pd.DataFrame,
    locations: list[str],
    timestamp_col: str,
) -> pd.DataFrame:
    """
    Convierte un DataFrame de formato ancho a formato largo.

    Para cada ubicación detectada extrae las columnas de temperatura, humedad
    y calidad de aire (si existe) y las apila en un único DataFrame con las
    columnas estándar del pipeline: ``sensor_id``, ``location``,
    ``temperature_c``, ``humidity_pct``, ``air_quality`` (opcional).

    Args:
        frame:         DataFrame en formato ancho ya con metadatos de trazabilidad.
        locations:     Lista de nombres de ubicación detectados (p.ej. ['salon', 'chambre']).
        timestamp_col: Nombre de la columna de timestamp en el DataFrame.

    Returns:
        DataFrame en formato largo con una fila por lectura de sensor.
    """
    meta_cols = [timestamp_col, "source_file", "source_line", "published_at", "raw_payload"]
    long_frames = []

    for loc in locations:
        temp_col = f"temperature_{loc}"
        hum_col = f"humidity_{loc}"
        air_col = f"air_{loc}"

        if temp_col not in frame.columns or hum_col not in frame.columns:
            continue

        sub = frame[meta_cols + [temp_col, hum_col]].copy()
        sub = sub.rename(columns={temp_col: "temperature_c", hum_col: "humidity_pct"})
        sub["sensor_id"] = loc
        sub["location"] = loc

        if air_col in frame.columns:
            sub["air_quality"] = pd.to_numeric(frame[air_col], errors="coerce")
            # Sensores sin módulo de calidad de aire reportan 0 → tratar como nulo
            sub.loc[sub["air_quality"] == 0, "air_quality"] = None
        else:
            sub["air_quality"] = None

        long_frames.append(sub)

    if not long_frames:
        raise ValueError("El pivot wide→long no produjo ninguna fila.")

    return pd.concat(long_frames, ignore_index=True)


def normalize_hdfs_payloads(ti=None) -> dict[str, Any]:
    """
    Tarea Airflow 5/9 — Normaliza los registros leídos de HDFS.

    Proceso:
    1. Lee todos los ficheros JSON Line de HDFS listados en el inventario.
    2. Aplana cada mensaje: extrae el ``payload`` y añade metadatos de trazabilidad.
    3. Detecta si el CSV está en formato ancho (wide) o largo (long):
       - Wide: múltiples columnas ``temperature_{loc}`` → pivot con melt.
         Resultado: una fila por timestamp × ubicación.
       - Long: columnas únicas de temperatura/humedad → detección estándar.
    4. Parsea timestamps a UTC (fallback a ``published_at`` si es necesario).
    5. Convierte temperatura y humedad a float; corrige humedad 0–1 → 0–100.
    6. Descarta filas con valores nulos en columnas esenciales.
    7. Añade bandas cualitativas de temperatura y humedad.

    Returns:
        Diccionario con la ruta del CSV normalizado, conteos, formato detectado
        y columnas/ubicaciones procesadas.
    """
    inventory = ti.xcom_pull(task_ids="verificar_archivos_hdfs")
    LOGGER.info("[5/9] normalizar | Leyendo %d ficheros desde HDFS", inventory["file_count"])
    raw_records = load_hdfs_records([file_info["path"] for file_info in inventory["files"]])
    if not raw_records:
        raise ValueError("No se pudieron leer registros JSON desde HDFS.")

    LOGGER.info("[5/9] normalizar | %d registros raw leidos de HDFS", len(raw_records))

    flattened_records = []
    for record in raw_records:
        payload = record.get("payload", {})
        normalized_payload = {
            normalize_header(key): value for key, value in payload.items()
        }
        normalized_payload["source_file"] = record.get("source_file")
        normalized_payload["source_line"] = record.get("source_line")
        normalized_payload["published_at"] = record.get("published_at")
        normalized_payload["raw_payload"] = json.dumps(payload, ensure_ascii=True)
        flattened_records.append(normalized_payload)

    frame = pd.DataFrame(flattened_records)
    if frame.empty:
        raise ValueError("La normalizacion no produjo registros.")

    timestamp_col = _pick_column(frame.columns.tolist(), TIMESTAMP_CANDIDATES)

    # ------------------------------------------------------------------ #
    # Detección de formato y pivot wide → long si es necesario            #
    # ------------------------------------------------------------------ #
    wide_locations = _detect_wide_format(frame.columns.tolist())
    detected_format = "wide" if wide_locations else "long"

    if wide_locations:
        LOGGER.info(
            "[5/9] normalizar | Formato ancho detectado | %d ubicaciones: %s",
            len(wide_locations), wide_locations,
        )
        frame = _melt_wide_to_long(frame, wide_locations, timestamp_col or "timestamp")
        temperature_column = "temperature_c"
        humidity_column = "humidity_pct"
        sensor_column = "sensor_id"
        location_column = "location"
        LOGGER.info(
            "[5/9] normalizar | Pivot wide→long completado: %d filas (%d ubicaciones × %d timestamps)",
            len(frame), len(wide_locations), len(raw_records),
        )
    else:
        temperature_column = _pick_column(frame.columns.tolist(), TEMPERATURE_CANDIDATES)
        humidity_column = _pick_column(frame.columns.tolist(), HUMIDITY_CANDIDATES)
        sensor_column = _pick_column(frame.columns.tolist(), SENSOR_CANDIDATES)
        location_column = _pick_column(frame.columns.tolist(), LOCATION_CANDIDATES)
        frame["air_quality"] = None

        if temperature_column is None or humidity_column is None:
            raise ValueError(
                "No se han podido detectar columnas de temperatura y humedad en los datos."
            )
        LOGGER.info(
            "[5/9] normalizar | Formato largo | temperatura: %s | humedad: %s | sensor: %s | ubicacion: %s",
            temperature_column, humidity_column, sensor_column, location_column,
        )

    # ------------------------------------------------------------------ #
    # Conversión de tipos                                                  #
    # ------------------------------------------------------------------ #
    if timestamp_col and timestamp_col in frame.columns:
        frame["event_ts"] = pd.to_datetime(frame[timestamp_col], errors="coerce", utc=True)
    else:
        frame["event_ts"] = pd.to_datetime(frame["published_at"], errors="coerce", utc=True)

    frame["event_ts"] = frame["event_ts"].fillna(
        pd.to_datetime(frame["published_at"], errors="coerce", utc=True)
    )
    frame["temperature_c"] = pd.to_numeric(frame[temperature_column], errors="coerce")
    frame["humidity_pct"] = pd.to_numeric(frame[humidity_column], errors="coerce")
    frame.loc[frame["humidity_pct"] <= 1, "humidity_pct"] = frame["humidity_pct"] * 100

    if "sensor_id" not in frame.columns:
        if sensor_column:
            frame["sensor_id"] = frame[sensor_column].fillna("unknown_sensor").astype(str)
        else:
            frame["sensor_id"] = frame["source_file"].astype(str) + "_" + frame["source_line"].astype(str)

    if "location" not in frame.columns:
        if location_column:
            frame["location"] = frame[location_column].fillna("unknown").astype(str)
        else:
            frame["location"] = "unknown"

    rows_before_drop = len(frame)
    frame = frame.dropna(subset=["event_ts", "temperature_c", "humidity_pct"]).copy()
    dropped = rows_before_drop - len(frame)
    if dropped:
        LOGGER.warning(
            "[5/9] normalizar | %d filas descartadas por valores nulos en columnas esenciales",
            dropped,
        )
    if frame.empty:
        raise ValueError("Todos los registros fueron descartados durante la normalizacion.")

    frame["temperature_band"] = frame["temperature_c"].apply(_temperature_band)
    frame["humidity_band"] = frame["humidity_pct"].apply(_humidity_band)
    frame["published_at"] = pd.to_datetime(frame["published_at"], errors="coerce", utc=True)
    frame["published_at"] = frame["published_at"].fillna(frame["event_ts"])
    frame["source_line"] = pd.to_numeric(frame["source_line"], errors="coerce").fillna(0).astype(int)

    output_cols = [
        "event_ts", "sensor_id", "location",
        "temperature_c", "humidity_pct", "air_quality",
        "temperature_band", "humidity_band",
        "source_file", "source_line", "published_at", "raw_payload",
    ]
    normalized_frame = frame[output_cols].sort_values(by=["event_ts", "sensor_id", "source_line"])

    # Deduplicar: si el topic Kafka acumuló mensajes de múltiples ejecuciones,
    # pueden existir filas con el mismo (source_file, source_line, sensor_id).
    # Eliminarlas aquí evita el error CardinalityViolation en el upsert de PostgreSQL.
    rows_before_dedup = len(normalized_frame)
    normalized_frame = normalized_frame.drop_duplicates(
        subset=["source_file", "source_line", "sensor_id"],
        keep="first",
    ).copy()
    duplicates_removed = rows_before_dedup - len(normalized_frame)
    if duplicates_removed > 0:
        LOGGER.warning(
            "[5/9] normalizar | %d filas duplicadas eliminadas "
            "(el topic tenia mensajes de ejecuciones anteriores)",
            duplicates_removed,
        )

    output_path = NORMALIZED_DIR / "sensor_readings_normalized.csv"
    normalized_frame.to_csv(output_path, index=False)

    LOGGER.info(
        "[5/9] normalizar | Normalizacion completada: %d filas -> %s",
        len(normalized_frame), output_path,
    )

    result = {
        "normalized_csv_path": str(output_path),
        "detected_format": detected_format,
        "raw_records_read": len(raw_records),
        "normalized_rows": len(normalized_frame),
        "locations": wide_locations if wide_locations else [location_column],
        "timestamp_column": timestamp_col,
        "temperature_column": temperature_column,
        "humidity_column": humidity_column,
        "normalized_at": utc_now().isoformat(),
    }

    json_dump(result, REPORTS_DIR / "normalization_report.json")
    return result
