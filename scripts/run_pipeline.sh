#!/usr/bin/env bash
# =============================================================================
# run_pipeline.sh — Levanta el entorno y ejecuta el pipeline completo
#
# Uso:
#   ./scripts/run_pipeline.sh           # levanta si no está corriendo y ejecuta
#   ./scripts/run_pipeline.sh --clean   # destruye volúmenes, levanta y ejecuta
#   ./scripts/run_pipeline.sh --logs    # solo muestra el resumen de artefactos
#
# Requisitos: docker, docker compose v2
# =============================================================================
set -euo pipefail

# ---------------------------------------------------------------------------
# Colores
# ---------------------------------------------------------------------------
RED=$'\033[0;31m'; GREEN=$'\033[0;32m'; YELLOW=$'\033[1;33m'
CYAN=$'\033[0;36m'; BOLD=$'\033[1m'; RESET=$'\033[0m'

info()    { echo -e "${CYAN}[INFO]${RESET}  $*"; }
success() { echo -e "${GREEN}[OK]${RESET}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${RESET}  $*"; }
error()   { echo -e "${RED}[ERROR]${RESET} $*" >&2; }
header()  { echo -e "\n${BOLD}${CYAN}══ $* ══${RESET}"; }

# ---------------------------------------------------------------------------
# Directorio raíz del proyecto (relativo al script)
# ---------------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$PROJECT_DIR"

AIRFLOW_CONTAINER="sensor-airflow"
POSTGRES_CONTAINER="sensor-postgres"
DAG_ID="sensor_ingestion_pipeline"
ARTIFACTS_DIR="$PROJECT_DIR/artifacts/reports"

ONLY_LOGS=false
CLEAN=false

for arg in "$@"; do
  case $arg in
    --clean) CLEAN=true ;;
    --logs)  ONLY_LOGS=true ;;
  esac
done

# ---------------------------------------------------------------------------
# Mostrar resumen de artefactos (también usado al final de la ejecución)
# ---------------------------------------------------------------------------
show_artifacts_summary() {
  header "Resumen de artefactos generados"

  local summary_file="$ARTIFACTS_DIR/pipeline_summary.json"
  if [[ -f "$summary_file" ]]; then
    local source_rows hdfs_files loaded_rows query_count
    source_rows=$(python3 -c "import json; d=json.load(open('$summary_file')); print(d.get('source_rows','?'))" 2>/dev/null || echo "?")
    hdfs_files=$(python3  -c "import json; d=json.load(open('$summary_file')); print(d.get('hdfs_files','?'))"  2>/dev/null || echo "?")
    loaded_rows=$(python3 -c "import json; d=json.load(open('$summary_file')); print(d.get('loaded_rows','?'))" 2>/dev/null || echo "?")
    query_count=$(python3 -c "import json; d=json.load(open('$summary_file')); print(d.get('query_count','?'))" 2>/dev/null || echo "?")

    echo -e "  ${BOLD}CSV filas leídas   :${RESET} $source_rows"
    echo -e "  ${BOLD}Ficheros en HDFS   :${RESET} $hdfs_files"
    echo -e "  ${BOLD}Filas en PostgreSQL:${RESET} $loaded_rows"
    echo -e "  ${BOLD}Consultas ejecutadas:${RESET} $query_count"
  else
    warn "No se encontró pipeline_summary.json — ¿se ejecutó el pipeline?"
  fi

  local md_file="$ARTIFACTS_DIR/analytics_summary.md"
  if [[ -f "$md_file" ]]; then
    echo ""
    echo -e "${BOLD}Conclusiones analíticas:${RESET}"
    grep "^-" "$md_file" | sed 's/^/  /'
  fi
}

# ---------------------------------------------------------------------------
# Solo logs (--logs)
# ---------------------------------------------------------------------------
if $ONLY_LOGS; then
  show_artifacts_summary
  exit 0
fi

# ---------------------------------------------------------------------------
# 1. Gestión del entorno Docker
# ---------------------------------------------------------------------------
header "1/4 · Entorno Docker"

if $CLEAN; then
  warn "Modo --clean: destruyendo volúmenes y contenedores existentes..."
  docker compose down -v --remove-orphans 2>&1 | tail -5
fi

info "Levantando servicios con docker compose..."
docker compose up -d 2>&1 | grep -E "Started|Healthy|Running|Error" || true

# ---------------------------------------------------------------------------
# 2. Esperar a que todos los servicios estén healthy
# ---------------------------------------------------------------------------
header "2/4 · Espera de servicios"

SERVICES=("sensor-postgres" "sensor-namenode" "sensor-datanode" "sensor-connect")
TIMEOUT_SERVICES=120
ELAPSED=0

for SERVICE in "${SERVICES[@]}"; do
  info "Esperando a que $SERVICE esté healthy..."
  ELAPSED=0
  until [[ $(docker inspect --format='{{.State.Health.Status}}' "$SERVICE" 2>/dev/null) == "healthy" ]]; do
    if (( ELAPSED >= TIMEOUT_SERVICES )); then
      error "$SERVICE no está healthy tras ${TIMEOUT_SERVICES}s"
      docker compose logs "$SERVICE" | tail -10
      exit 1
    fi
    sleep 3; (( ELAPSED+=3 ))
    echo -n "."
  done
  echo ""
  success "$SERVICE healthy"
done

# ---------------------------------------------------------------------------
# 3. Esperar a que Airflow inicialice (webserver + scheduler + DAG cargado)
# ---------------------------------------------------------------------------
header "3/4 · Inicialización de Airflow"

TIMEOUT_AIRFLOW=90
ELAPSED=0
info "Esperando a que Airflow cargue el DAG '$DAG_ID'..."
until docker exec "$AIRFLOW_CONTAINER" airflow dags list 2>/dev/null | grep -q "$DAG_ID"; do
  if (( ELAPSED >= TIMEOUT_AIRFLOW )); then
    error "Airflow no cargó el DAG en ${TIMEOUT_AIRFLOW}s"
    docker compose logs airflow | tail -15
    exit 1
  fi
  sleep 5; (( ELAPSED+=5 ))
  echo -n "."
done
echo ""
success "Airflow operativo — DAG '$DAG_ID' disponible"

docker exec "$AIRFLOW_CONTAINER" airflow dags unpause "$DAG_ID" > /dev/null 2>&1 || true

# ---------------------------------------------------------------------------
# 4. Ejecutar el pipeline y mostrar logs por fase
# ---------------------------------------------------------------------------
header "4/4 · Ejecución del pipeline"

info "Lanzando 'airflow dags test $DAG_ID'..."
echo ""

# Ejecutamos dags test y filtramos la salida por fases [N/9]
# Las líneas de progreso de Kafka se suprimen para no saturar la salida
docker exec "$AIRFLOW_CONTAINER" airflow dags test "$DAG_ID" 2>&1 \
  | sed 's/\x1b\[[0-9;]*[mGKHF]//g' \
  | grep --line-buffered -E "\[./9\]|ERROR|Traceback|raise " \
  | grep -v "Progreso:" \
  | sed \
      -e "s/\[1\/9\]/${GREEN}[1\/9]${RESET}/g" \
      -e "s/\[2\/9\]/${GREEN}[2\/9]${RESET}/g" \
      -e "s/\[3\/9\]/${GREEN}[3\/9]${RESET}/g" \
      -e "s/\[4\/9\]/${GREEN}[4\/9]${RESET}/g" \
      -e "s/\[5\/9\]/${GREEN}[5\/9]${RESET}/g" \
      -e "s/\[6\/9\]/${GREEN}[6\/9]${RESET}/g" \
      -e "s/\[7\/9\]/${GREEN}[7\/9]${RESET}/g" \
      -e "s/\[8\/9\]/${GREEN}[8\/9]${RESET}/g" \
      -e "s/\[9\/9\]/${GREEN}[9\/9]${RESET}/g" \
      -e "s/ERROR/${RED}ERROR${RESET}/g" \
  | sed 's/\[\(.*\)\] {.*} INFO - //' \
  | sed 's/\[\(.*\)\] {.*} WARNING - /⚠  /'

PIPELINE_EXIT=${PIPESTATUS[0]}

echo ""
if (( PIPELINE_EXIT != 0 )); then
  error "El pipeline terminó con errores (exit $PIPELINE_EXIT)"
  exit "$PIPELINE_EXIT"
fi
success "Pipeline completado sin errores"

# ---------------------------------------------------------------------------
# 5. Resumen final de artefactos
# ---------------------------------------------------------------------------
show_artifacts_summary

echo ""
success "Pipeline listo. Usa './scripts/run_queries.sh' para explorar los resultados."
