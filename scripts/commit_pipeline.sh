#!/usr/bin/env bash
# =============================================================================
# commit_pipeline.sh - Commits atomicos del entregable en orden logico
#
# Uso:
#   ./scripts/commit_pipeline.sh
#
# Requisito:
#   ejecutar en la rama feat/dag con los cambios sin commitear.
# =============================================================================
set -euo pipefail

CYAN=$'\033[0;36m'
GREEN=$'\033[0;32m'
YELLOW=$'\033[1;33m'
BOLD=$'\033[1m'
RESET=$'\033[0m'

step() { echo -e "\n${BOLD}${CYAN}▶ $*${RESET}"; }
ok()   { echo -e "${GREEN}✓ $*${RESET}"; }
warn() { echo -e "${YELLOW}! $*${RESET}"; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$PROJECT_DIR"

BRANCH="$(git rev-parse --abbrev-ref HEAD)"
if [[ "$BRANCH" != "feat/dag" ]]; then
  echo "Este script debe ejecutarse en la rama feat/dag (actual: $BRANCH)" >&2
  exit 1
fi

stage_paths() {
  git add -A -- "$@" 2>/dev/null || true
}

commit_if_staged() {
  local message="$1"
  if git diff --cached --quiet; then
    warn "Sin cambios en este paso; se omite el commit."
    return 0
  fi
  git commit -m "$message"
}

step "Estado inicial"
git status --short

# ---------------------------------------------------------------------------
# 1. Limpieza
# ---------------------------------------------------------------------------
step "1/15 · chore: remove demo DAGs and generated Airflow files"
stage_paths \
  src/dags_demo \
  airflow/airflow-webserver.pid \
  airflow/airflow.cfg \
  airflow/airflow.db \
  airflow/webserver_config.py
commit_if_staged "$(cat <<'EOF'
chore: remove demo DAGs and generated Airflow files

Remove classroom demo DAGs and generated Airflow runtime files that were
tracked by mistake. These files do not belong to the deliverable pipeline
and only add noise to the repository history.
EOF
)"
ok "Paso 1 completado"

# ---------------------------------------------------------------------------
# 2. Reglas de limpieza e ignorados
# ---------------------------------------------------------------------------
step "2/15 · chore: ignore generated runtime, artifacts and local docs"
stage_paths .gitignore
commit_if_staged "$(cat <<'EOF'
chore: tighten gitignore for runtime artifacts and local documentation

Ignore Airflow runtime files, Python local caches and the memoria-latex
workspace so the repository only versions the functional deliverable.
Keep artifacts directories trackable via .gitkeep without versioning the
generated JSON and CSV outputs.
EOF
)"
ok "Paso 2 completado"

# ---------------------------------------------------------------------------
# 3. Infraestructura base
# ---------------------------------------------------------------------------
step "3/15 · feat(infra): configure the containerized pipeline stack"
stage_paths Dockerfile.airflow Dockerfile.connect docker-compose.yml init-airflow.sh
commit_if_staged "$(cat <<'EOF'
feat(infra): configure the containerized pipeline stack

Add the Docker image for Kafka Connect, install the Python dependencies
required by the DAG runtime, wire the full stack in docker-compose and
bootstrap Airflow with the default admin user and Postgres connection.
EOF
)"
ok "Paso 3 completado"

# ---------------------------------------------------------------------------
# 4. Base comun del pipeline
# ---------------------------------------------------------------------------
step "4/15 · feat(pipeline): add shared package configuration"
stage_paths src/pipeline/__init__.py src/pipeline/config.py src/pipeline/utils.py
commit_if_staged "$(cat <<'EOF'
feat(pipeline): add shared package configuration

Introduce the reusable pipeline package with central configuration and
helper utilities for timestamps and JSON artifact persistence.
EOF
)"
ok "Paso 4 completado"

# ---------------------------------------------------------------------------
# 5. Ingestion CSV
# ---------------------------------------------------------------------------
step "5/15 · feat(pipeline): add CSV ingestion profiling"
stage_paths src/pipeline/ingest.py
commit_if_staged "$(cat <<'EOF'
feat(pipeline): add CSV ingestion profiling

Implement the first DAG task to discover the input CSV, inspect its schema,
count source rows and persist the source profile used by downstream steps.
EOF
)"
ok "Paso 5 completado"

# ---------------------------------------------------------------------------
# 6. Publicacion en Kafka
# ---------------------------------------------------------------------------
step "6/15 · feat(pipeline): add Kafka publication task"
stage_paths src/pipeline/kafka_ops.py
commit_if_staged "$(cat <<'EOF'
feat(pipeline): add Kafka publication task

Publish CSV rows as JSON messages, recreate the topic when needed and
reset the HDFS sink connector in a clean order before each execution.
EOF
)"
ok "Paso 6 completado"

# ---------------------------------------------------------------------------
# 7. HDFS
# ---------------------------------------------------------------------------
step "7/15 · feat(pipeline): add HDFS synchronization and verification"
stage_paths src/pipeline/hdfs_ops.py
commit_if_staged "$(cat <<'EOF'
feat(pipeline): add HDFS synchronization and verification

Wait for Kafka Connect to materialize data in HDFS, verify the expected
files are present and expose a cleanup helper for the topic directory.
EOF
)"
ok "Paso 7 completado"

# ---------------------------------------------------------------------------
# 8. Normalizacion
# ---------------------------------------------------------------------------
step "8/15 · feat(pipeline): add normalization and feature engineering"
stage_paths src/pipeline/normalize.py
commit_if_staged "$(cat <<'EOF'
feat(pipeline): add normalization and feature engineering

Transform the source payload from wide to long format, standardize types,
derive environmental bands and export the normalized dataset used by the
PostgreSQL load step.
EOF
)"
ok "Paso 8 completado"

# ---------------------------------------------------------------------------
# 9. PostgreSQL
# ---------------------------------------------------------------------------
step "9/15 · feat(pipeline): add PostgreSQL schema and bulk load"
stage_paths src/pipeline/postgres_ops.py
commit_if_staged "$(cat <<'EOF'
feat(pipeline): add PostgreSQL schema and bulk load

Create the sensor_readings table with an idempotent uniqueness constraint
and load the normalized CSV with batched upserts safe for repeated runs.
EOF
)"
ok "Paso 9 completado"

# ---------------------------------------------------------------------------
# 10. Analitica
# ---------------------------------------------------------------------------
step "10/15 · feat(analytics): add SQL queries and result persistence"
stage_paths src/pipeline/analytics.py src/pipeline/results.py sql/analytics_queries.sql
commit_if_staged "$(cat <<'EOF'
feat(analytics): add SQL queries and result persistence

Add the ten analytical queries, execute them from the DAG and persist both
the raw result set and the final pipeline summary artifacts.
EOF
)"
ok "Paso 10 completado"

# ---------------------------------------------------------------------------
# 11. DAG principal
# ---------------------------------------------------------------------------
step "11/15 · feat(dag): add the sensor ingestion DAG"
stage_paths airflow/dags/sensor_ingestion_pipeline.py
commit_if_staged "$(cat <<'EOF'
feat(dag): add the sensor ingestion DAG

Wire the nine required tasks into a single sequential Airflow DAG that
orchestrates ingestion, HDFS verification, normalization, PostgreSQL load
and analytical reporting.
EOF
)"
ok "Paso 11 completado"

# ---------------------------------------------------------------------------
# 12. Conector
# ---------------------------------------------------------------------------
step "12/15 · feat(connectors): add Kafka Connect HDFS sink config"
stage_paths connectors/sensor_hdfs_sink.json
commit_if_staged "$(cat <<'EOF'
feat(connectors): add Kafka Connect HDFS sink config

Version the connector definition used to write Kafka messages into HDFS
with the flush and rotation parameters expected by the pipeline.
EOF
)"
ok "Paso 12 completado"

# ---------------------------------------------------------------------------
# 13. Datos y estructura de artefactos
# ---------------------------------------------------------------------------
step "13/15 · feat(data): add input dataset and artifact scaffolding"
stage_paths data artifacts
commit_if_staged "$(cat <<'EOF'
feat(data): add input dataset and artifact scaffolding

Add the source CSV used by the deliverable and keep the artifacts folders
tracked with .gitkeep so the runtime outputs have a stable destination.
EOF
)"
ok "Paso 13 completado"

# ---------------------------------------------------------------------------
# 14. Scripts de operacion y versionado
# ---------------------------------------------------------------------------
step "14/15 · feat(scripts): add execution and commit helpers"
stage_paths scripts/run_pipeline.sh scripts/run_queries.sh scripts/commit_pipeline.sh
commit_if_staged "$(cat <<'EOF'
feat(scripts): add execution and commit helpers

Add the operational scripts to run the pipeline, inspect analytical
queries and recreate the repository history with atomic conventional
commits from the current working tree.
EOF
)"
ok "Paso 14 completado"

# ---------------------------------------------------------------------------
# 15. Documentacion
# ---------------------------------------------------------------------------
step "15/15 · docs: refresh README with the current repository state"
stage_paths README.md
commit_if_staged "$(cat <<'EOF'
docs: refresh README with the current repository state

Document the latest architecture, dataset metrics, helper scripts,
versioning workflow and cleanup rules used to keep the repository ready
for delivery.
EOF
)"
ok "Paso 15 completado"

echo ""
echo -e "${BOLD}${CYAN}══ Historial generado frente a main ══${RESET}"
git log --oneline --decorate main..HEAD
