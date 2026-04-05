#!/usr/bin/env bash
# =============================================================================
# run_queries.sh — Consultas analíticas del pipeline de sensores
#
# Uso:
#   ./scripts/run_queries.sh              # menú interactivo
#   ./scripts/run_queries.sh <número>     # ejecuta la query N directamente
#   ./scripts/run_queries.sh --all        # ejecuta las 10 queries
#
# Ejemplos:
#   ./scripts/run_queries.sh 1
#   ./scripts/run_queries.sh 9
#   ./scripts/run_queries.sh --all
# =============================================================================

BOLD="\033[1m"
CYAN="\033[1;36m"
GREEN="\033[1;32m"
YELLOW="\033[1;33m"
RED="\033[0;31m"
RESET="\033[0m"

POSTGRES_CONTAINER="sensor-postgres"
TABLE="sensor_readings"

check_postgres() {
  if ! docker exec "$POSTGRES_CONTAINER" pg_isready -U airflow -q 2>/dev/null; then
    echo -e "${RED}[ERROR]${RESET} PostgreSQL no disponible. Ejecuta primero: ./scripts/run_pipeline.sh"
    exit 1
  fi
  local count
  count=$(docker exec "$POSTGRES_CONTAINER" psql -U airflow -d airflow -t -A \
    -c "SELECT COUNT(*) FROM $TABLE;" 2>/dev/null || echo "0")
  if [[ "$count" -eq 0 ]]; then
    echo -e "${RED}[ERROR]${RESET} La tabla '$TABLE' está vacía. Ejecuta el pipeline primero."
    exit 1
  fi
}

# ---------------------------------------------------------------------------
# Descripciones
# ---------------------------------------------------------------------------
declare -A DESCRIPTIONS
DESCRIPTIONS[1]="Media de temperatura y humedad por ubicación"
DESCRIPTIONS[2]="Extremos diarios de temperatura (sensores interiores)"
DESCRIPTIONS[3]="Sensores con picos de temperatura más altos"
DESCRIPTIONS[4]="Lecturas con humedad crítica por ubicación (>70 % o <30 %)"
DESCRIPTIONS[5]="Porcentaje de lecturas en rango de confort ISO 7730 (18–26 °C, 30–60 %)"
DESCRIPTIONS[6]="Perfil horario de temperatura media por ubicación interior"
DESCRIPTIONS[7]="Variabilidad (desviación típica) de temperatura y humedad por sensor"
DESCRIPTIONS[8]="Distribución de lecturas por banda de temperatura y humedad"
DESCRIPTIONS[9]="Score de riesgo ambiental compuesto por ubicación (0–100)"
DESCRIPTIONS[10]="Variación de temperatura entre la primera y la última lectura por sensor"

# ---------------------------------------------------------------------------
# Queries (TABLE sustituida por el valor de $TABLE)
# ---------------------------------------------------------------------------
declare -A QUERIES

QUERIES[1]="
SELECT
    location,
    ROUND(AVG(temperature_c)::numeric, 2)  AS avg_temperature_c,
    ROUND(AVG(humidity_pct)::numeric, 2)   AS avg_humidity_pct,
    COUNT(*)                               AS readings
FROM $TABLE
GROUP BY location
ORDER BY avg_temperature_c DESC;"

QUERIES[2]="
SELECT
    DATE(event_ts)                              AS day,
    ROUND(MIN(temperature_c)::numeric, 2)       AS min_temperature_c,
    ROUND(AVG(temperature_c)::numeric, 2)       AS avg_temperature_c,
    ROUND(MAX(temperature_c)::numeric, 2)       AS max_temperature_c,
    COUNT(*)                                    AS readings
FROM $TABLE
WHERE location != 'exterieur'
GROUP BY DATE(event_ts)
ORDER BY day;"

QUERIES[3]="
SELECT
    sensor_id,
    location,
    ROUND(MAX(temperature_c)::numeric, 2)  AS max_temperature_c,
    ROUND(AVG(temperature_c)::numeric, 2)  AS avg_temperature_c,
    COUNT(*)                               AS readings
FROM $TABLE
GROUP BY sensor_id, location
ORDER BY max_temperature_c DESC;"

QUERIES[4]="
SELECT
    location,
    COUNT(*) FILTER (WHERE humidity_pct > 70)  AS humid_events,
    COUNT(*) FILTER (WHERE humidity_pct < 30)  AS dry_events,
    ROUND(AVG(humidity_pct)::numeric, 2)        AS avg_humidity_pct
FROM $TABLE
GROUP BY location
ORDER BY humid_events DESC, dry_events DESC;"

QUERIES[5]="
SELECT
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE temperature_c BETWEEN 18 AND 26
              AND humidity_pct  BETWEEN 30 AND 60
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS comfort_pct,
    COUNT(*) AS total_readings
FROM $TABLE
WHERE location != 'exterieur';"

QUERIES[6]="
SELECT
    EXTRACT(HOUR FROM event_ts)::int          AS hora,
    location,
    ROUND(AVG(temperature_c)::numeric, 2)     AS avg_temperature_c,
    ROUND(MIN(temperature_c)::numeric, 2)     AS min_temperature_c,
    ROUND(MAX(temperature_c)::numeric, 2)     AS max_temperature_c,
    COUNT(*)                                  AS readings
FROM $TABLE
WHERE location != 'exterieur'
GROUP BY hora, location
ORDER BY hora, location;"

QUERIES[7]="
SELECT
    sensor_id,
    location,
    ROUND(STDDEV(temperature_c)::numeric, 3)  AS stddev_temperature_c,
    ROUND(STDDEV(humidity_pct)::numeric, 3)   AS stddev_humidity_pct,
    ROUND(AVG(temperature_c)::numeric, 2)     AS avg_temperature_c,
    COUNT(*)                                  AS readings
FROM $TABLE
GROUP BY sensor_id, location
ORDER BY stddev_temperature_c DESC NULLS LAST;"

QUERIES[8]="
SELECT
    temperature_band,
    humidity_band,
    COUNT(*)                                                            AS lecturas,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)                 AS pct_total
FROM $TABLE
GROUP BY temperature_band, humidity_band
ORDER BY lecturas DESC;"

QUERIES[9]="
SELECT
    location,
    COUNT(*)                                                                         AS total_readings,
    ROUND(100.0 * COUNT(*) FILTER (WHERE temperature_c > 28)
          / NULLIF(COUNT(*), 0), 1)                                                  AS pct_temp_alta,
    ROUND(100.0 * COUNT(*) FILTER (WHERE humidity_pct > 70 OR humidity_pct < 30)
          / NULLIF(COUNT(*), 0), 1)                                                  AS pct_humedad_critica,
    ROUND((MAX(temperature_c) - MIN(temperature_c))::numeric, 2)                     AS amplitud_termica_c,
    ROUND((
        0.40 * (100.0 * COUNT(*) FILTER (WHERE temperature_c > 28)
                / NULLIF(COUNT(*), 0))
      + 0.40 * (100.0 * COUNT(*) FILTER (WHERE humidity_pct > 70 OR humidity_pct < 30)
                / NULLIF(COUNT(*), 0))
      + 0.20 * LEAST((MAX(temperature_c) - MIN(temperature_c)) * 5.0, 100)
    )::numeric, 1)                                                                   AS score_riesgo
FROM $TABLE
GROUP BY location
ORDER BY score_riesgo DESC;"

QUERIES[10]="
SELECT
    sensor_id,
    location,
    ROUND(primera_temp::numeric, 2)                                AS temp_inicial_c,
    ROUND(ultima_temp::numeric, 2)                                 AS temp_final_c,
    ROUND((ultima_temp - primera_temp)::numeric, 2)                AS variacion_c,
    primera_lectura,
    ultima_lectura,
    ROUND((EXTRACT(EPOCH FROM (ultima_lectura - primera_lectura)) / 86400)::numeric, 1)
                                                                   AS dias_monitorizados
FROM (
    SELECT
        sensor_id,
        location,
        FIRST_VALUE(temperature_c) OVER w  AS primera_temp,
        LAST_VALUE(temperature_c)  OVER w  AS ultima_temp,
        FIRST_VALUE(event_ts)      OVER w  AS primera_lectura,
        LAST_VALUE(event_ts)       OVER w  AS ultima_lectura,
        ROW_NUMBER() OVER (PARTITION BY sensor_id ORDER BY event_ts DESC) AS rn
    FROM $TABLE
    WINDOW w AS (
        PARTITION BY sensor_id
        ORDER BY event_ts
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
) ranked
WHERE rn = 1
ORDER BY ABS(ultima_temp - primera_temp) DESC;"

# ---------------------------------------------------------------------------
# Ejecutar una query
# ---------------------------------------------------------------------------
run_query() {
  local n="$1"
  echo ""
  echo -e "${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"
  echo -e "${BOLD}Q${n}: ${DESCRIPTIONS[$n]}${RESET}"
  echo -e "${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"
  echo -e "${GREEN}${QUERIES[$n]}${RESET}"
  echo -e "${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"
  echo ""

  docker exec "$POSTGRES_CONTAINER" psql \
    -U airflow -d airflow \
    -P pager=off \
    -c "${QUERIES[$n]}"
}

# ---------------------------------------------------------------------------
# Modo --all
# ---------------------------------------------------------------------------
if [[ "$1" == "--all" ]]; then
  check_postgres
  for i in $(seq 1 10); do
    run_query "$i"
  done
  exit 0
fi

# ---------------------------------------------------------------------------
# Argumento numérico directo
# ---------------------------------------------------------------------------
if [[ -n "$1" ]]; then
  if ! [[ "$1" =~ ^([1-9]|10)$ ]]; then
    echo -e "${RED}[ERROR]${RESET} Opción no válida: '$1'. Usa un número del 1 al 10 o --all."
    exit 1
  fi
  check_postgres
  run_query "$1"
  exit 0
fi

# ---------------------------------------------------------------------------
# Menú interactivo
# ---------------------------------------------------------------------------
check_postgres

while true; do
  clear
  echo -e "${CYAN}╔══════════════════════════════════════════════════════════╗${RESET}"
  echo -e "${CYAN}║       Sensor Pipeline — Consultas Analíticas             ║${RESET}"
  echo -e "${CYAN}╚══════════════════════════════════════════════════════════╝${RESET}"
  echo ""
  for i in $(seq 1 10); do
    echo -e "  ${BOLD}[$i]${RESET} ${DESCRIPTIONS[$i]}"
  done
  echo ""
  echo -e "  ${BOLD}[0]${RESET} Salir"
  echo ""
  echo -ne "${YELLOW}Selecciona una query (0-10): ${RESET}"
  read -r CHOICE

  if [[ "$CHOICE" == "0" ]]; then
    echo "Hasta luego."
    exit 0
  fi

  if ! [[ "$CHOICE" =~ ^([1-9]|10)$ ]]; then
    echo -e "\n${YELLOW}Opción no válida.${RESET}"
    sleep 1
    continue
  fi

  run_query "$CHOICE"

  echo ""
  echo -ne "${YELLOW}Pulsa Enter para volver al menú...${RESET}"
  read -r
done
