"""
Configuración centralizada del pipeline de sensores.

Todas las constantes y variables de entorno se definen aquí y se importan
desde los demás módulos. Cambiar un valor en este fichero propaga el cambio
a todo el pipeline sin necesidad de editar cada módulo por separado.
"""

import logging
import os
from pathlib import Path

# ---------------------------------------------------------------------------
# Logger compartido
# ---------------------------------------------------------------------------

LOGGER = logging.getLogger("pipeline")

# ---------------------------------------------------------------------------
# Rutas del proyecto
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(os.getenv("PIPELINE_PROJECT_ROOT", "/opt/project"))
INPUT_DIR = PROJECT_ROOT / "data" / "input"
ARTIFACTS_DIR = PROJECT_ROOT / "artifacts"
REPORTS_DIR = ARTIFACTS_DIR / "reports"
NORMALIZED_DIR = ARTIFACTS_DIR / "normalized"
CONNECTOR_TEMPLATE_PATH = PROJECT_ROOT / "connectors" / "sensor_hdfs_sink.json"
ANALYTICS_SQL_PATH = PROJECT_ROOT / "sql" / "analytics_queries.sql"

# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv("PIPELINE_KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("PIPELINE_KAFKA_TOPIC", "sensor_readings")

# ---------------------------------------------------------------------------
# Kafka Connect
# ---------------------------------------------------------------------------

CONNECT_URL = os.getenv("PIPELINE_CONNECT_URL", "http://connect:8083")
CONNECTOR_NAME = os.getenv("PIPELINE_CONNECTOR_NAME", "sensor_hdfs_sink")

# ---------------------------------------------------------------------------
# HDFS
# ---------------------------------------------------------------------------

HDFS_URI = os.getenv("PIPELINE_HDFS_URI", "hdfs://namenode:8020")
HDFS_WEB_URL = os.getenv("PIPELINE_HDFS_WEB_URL", "http://namenode:9870")
HDFS_TOPICS_DIR = os.getenv("PIPELINE_HDFS_TOPICS_DIR", "/data/sensors/raw").rstrip("/")

# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------

POSTGRES_CONN_ID = os.getenv("PIPELINE_POSTGRES_CONN_ID", "postgres_default")
TABLE_NAME = "sensor_readings"

# ---------------------------------------------------------------------------
# Entrada CSV
# ---------------------------------------------------------------------------

CSV_GLOB = os.getenv("PIPELINE_INPUT_GLOB", "*.csv")

# ---------------------------------------------------------------------------
# Tiempos de espera y reintentos
# ---------------------------------------------------------------------------

WAIT_TIMEOUT_SECONDS = int(os.getenv("PIPELINE_WAIT_TIMEOUT_SECONDS", "180"))
WAIT_POLL_SECONDS = int(os.getenv("PIPELINE_WAIT_POLL_SECONDS", "5"))
# Margen de espera tras detectar estabilidad de ficheros HDFS.
# Debe ser significativamente mayor que rotate.interval.ms del conector (10 000 ms).
HDFS_ROTATE_GRACE_SECONDS = int(os.getenv("PIPELINE_HDFS_ROTATE_GRACE_SECONDS", "25"))
# Tamaño de batch del conector HDFS Sink (flush.size en sensor_hdfs_sink.json).
# Se usa en verify_hdfs_files para calcular el mínimo de ficheros esperados y
# esperar activamente el último batch parcial si aún no ha sido rotado.
HDFS_FLUSH_SIZE = int(os.getenv("PIPELINE_HDFS_FLUSH_SIZE", "500"))
BOOTSTRAP_RETRIES = 12
BOOTSTRAP_SLEEP_SECONDS = 5

# ---------------------------------------------------------------------------
# Detección flexible de columnas del CSV
#
# Cada tupla lista los nombres de columna reconocidos para ese concepto,
# ordenados de más específico a más genérico. Se usa fuzzy matching en
# normalize.py para soportar distintos esquemas de CSV.
# ---------------------------------------------------------------------------

TIMESTAMP_CANDIDATES = (
    "timestamp",
    "datetime",
    "date_time",
    "date",
    "time",
    "formatted_date",
)
TEMPERATURE_CANDIDATES = (
    "temperature_c",
    "temperature",
    "temp",
    "temperature_celsius",
    "apparenttemperature_c",
    "apparenttemperature",
)
HUMIDITY_CANDIDATES = (
    "humidity_pct",
    "humidity",
    "relative_humidity",
)
SENSOR_CANDIDATES = (
    "sensor_id",
    "device_id",
    "device",
    "station",
    "station_id",
    "sensor",
)
LOCATION_CANDIDATES = (
    "location",
    "city",
    "room",
    "zone",
    "site",
)
