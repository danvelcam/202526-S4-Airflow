# Sesión 4 — Pipeline de Datos con Airflow

Pipeline de datos de extremo a extremo orquestado con Apache Airflow:

```
CSV → Kafka → Kafka Connect → HDFS → Airflow → PostgreSQL → consultas analíticas
```

## Stack

| Servicio | Imagen | Puerto |
|---|---|---|
| Apache Airflow 2.9.3 | `apache/airflow:2.9.3-python3.9` | 8081 |
| Apache Kafka (KRaft) | `confluentinc/cp-kafka:7.9.0` | 9092 |
| Kafka Connect + HDFS3 Sink | build local | 8083 |
| HDFS NameNode | `bde2020/hadoop-namenode` | 9870 / 8020 |
| HDFS DataNode | `bde2020/hadoop-datanode` | 9864 |
| PostgreSQL 15 | `postgres:15` | 5432 |

## Estado actual del repositorio

- El desarrollo funcional del entregable vive en la rama `feat/dag`.
- El repositorio se mantiene limpio excluyendo ficheros runtime de Airflow, artefactos generados y toda la carpeta `memoria-latex/`.
- El helper `./scripts/commit_pipeline.sh` crea commits atómicos con conventional commits siguiendo el orden lógico de construcción del proyecto.

## Estructura del repositorio

```
.
├── airflow/dags/
│   └── sensor_ingestion_pipeline.py   # DAG principal (9 tareas)
├── connectors/
│   └── sensor_hdfs_sink.json          # Configuración del conector HDFS Sink
├── data/input/
│   └── home_temperature_and_humidity_smoothed_filled.csv
├── scripts/
│   ├── run_pipeline.sh                # Levanta el entorno y ejecuta el pipeline
│   ├── run_queries.sh                 # Lanzador interactivo de consultas analíticas
│   └── commit_pipeline.sh             # Crea commits atómicos en orden lógico
├── sql/
│   └── analytics_queries.sql          # 10 consultas analíticas nombradas
├── src/pipeline/
│   ├── config.py                      # Variables de entorno centralizadas
│   ├── ingest.py                      # Tarea 1: lectura y perfil del CSV
│   ├── kafka_ops.py                   # Tarea 2: publicación en Kafka
│   ├── hdfs_ops.py                    # Tareas 3-4: espera y verificación en HDFS
│   ├── normalize.py                   # Tarea 5: normalización wide→long
│   ├── postgres_ops.py                # Tareas 6-7: creación de tabla y carga
│   ├── analytics.py                   # Tarea 8: ejecución de consultas
│   ├── results.py                     # Tarea 9: persistencia del resumen final
│   └── utils.py                       # Utilidades compartidas
├── artifacts/
│   ├── reports/                       # JSON y Markdown generados por cada tarea
│   └── normalized/                    # CSV normalizado resultado del pipeline
├── Dockerfile.airflow
├── Dockerfile.connect
├── docker-compose.yml
└── init-airflow.sh
```

## DAG: `sensor_ingestion_pipeline`

El DAG implementa exactamente las 9 tareas exigidas en el enunciado en cadena secuencial:

| # | Task ID | Módulo | Descripción |
|---|---|---|---|
| 1 | `leer_csv` | `ingest.py` | Localiza el CSV, cuenta filas e inspecciona cabeceras |
| 2 | `publicar_mensajes_kafka` | `kafka_ops.py` | Publica cada fila como mensaje JSON en Kafka |
| 3 | `esperar_escritura_hdfs` | `hdfs_ops.py` | Polling del conector hasta confirmar escritura en HDFS |
| 4 | `verificar_archivos_hdfs` | `hdfs_ops.py` | Inventario de ficheros y bytes en HDFS |
| 5 | `transformar_normalizar_datos` | `normalize.py` | Pivot wide→long, tipado, bandas de temperatura y humedad |
| 6 | `crear_tabla_postgres` | `postgres_ops.py` | `CREATE TABLE IF NOT EXISTS` con restricción UNIQUE |
| 7 | `cargar_datos_postgres` | `postgres_ops.py` | Upsert por lotes de 500 filas con `ON CONFLICT DO UPDATE` |
| 8 | `ejecutar_consultas_analiticas` | `analytics.py` | Ejecuta las 10 consultas y persiste los resultados |
| 9 | `guardar_logs_resultados` | `results.py` | Genera `pipeline_summary.json` y `analytics_summary.md` |

## Dataset

Lecturas de temperatura y humedad de una vivienda doméstica con 4 sensores:
`salon`, `chambre`, `bureau`, `exterieur`.

- **Fichero:** `data/input/home_temperature_and_humidity_smoothed_filled.csv`
- **Filas fuente:** 8 137 timestamps
- **Formato:** wide (una columna por sensor por tipo de medida)
- **Periodo:** 18/08/2023 – 09/11/2023 (frecuencia ~15 min)
- **Tras normalización:** 32 548 filas (8 137 × 4 ubicaciones)

## Arranque rápido

### Opción A — script automático (recomendado)

```bash
./scripts/run_pipeline.sh           # levanta servicios y ejecuta el pipeline
./scripts/run_pipeline.sh --clean   # destruye volúmenes y vuelve a empezar
./scripts/run_pipeline.sh --logs    # muestra únicamente el resumen de artefactos
```

El script espera a que todos los servicios estén `healthy` antes de lanzar el DAG.
La primera ejecución puede tardar 3-5 minutos por la construcción de imágenes.

### Opción B — manual

```bash
docker compose up -d --build
# Acceder a http://localhost:8081 (admin/admin) y activar el DAG
```

## Versionado del entregable

Para dejar el repositorio listo para subir cambios sin arrastrar ficheros temporales:

```bash
git status
./scripts/commit_pipeline.sh
```

El script:

- elimina del histórico pendiente los DAGs de demo y los ficheros runtime de Airflow que no forman parte del entregable;
- versiona solo los ficheros funcionales del pipeline;
- deja fuera `memoria-latex/` y los artefactos generados;
- crea una secuencia de commits atómicos con prefijos `chore:`, `feat:` y `docs:`.

## Consultas analíticas

Las 10 consultas definidas en `sql/analytics_queries.sql` se ejecutan automáticamente durante el pipeline. También se pueden relanzar de forma interactiva:

```bash
./scripts/run_queries.sh          # menú interactivo
./scripts/run_queries.sh <N>      # consulta directa (1–10)
./scripts/run_queries.sh --all    # todas en secuencia
```

| # | Consulta |
|---|---|
| 1 | Media de temperatura y humedad por ubicación |
| 2 | Extremos diarios de temperatura |
| 3 | Sensores con picos más altos |
| 4 | Ubicaciones con humedad crítica (>70 % o <30 %) |
| 5 | Porcentaje de lecturas en rango de confort ISO 7730 |
| 6 | Perfil horario de temperatura interior |
| 7 | Variabilidad por sensor (desviación típica) |
| 8 | Distribución por bandas ambientales |
| 9 | Score de riesgo ambiental por ubicación |
| 10 | Evolución térmica por sensor (primera vs última lectura) |

## Resultados de la última ejecución

| Métrica | Valor |
|---|---|
| Filas CSV fuente | 8 137 |
| Ficheros en HDFS | 17 |
| Filas en PostgreSQL | 32 548 |
| Consultas ejecutadas | 10 |

Los artefactos se generan en `artifacts/`:

```
artifacts/reports/
  ├── source_profile.json
  ├── kafka_publication.json
  ├── hdfs_inventory.json
  ├── normalization_report.json
  ├── table_creation.json
  ├── postgres_load.json
  ├── analytics_results.json
  ├── analytics_summary.md
  └── pipeline_summary.json
artifacts/normalized/
  └── sensor_readings_normalized.csv
```

## Servicios expuestos

| Servicio | URL / host |
|---|---|
| Airflow UI | http://localhost:8081 — `admin` / `admin` |
| Kafka Connect REST | http://localhost:8083 |
| HDFS NameNode UI | http://localhost:9870 |
| PostgreSQL | `localhost:5432` — `airflow` / `airflow` |
| Kafka bootstrap | `localhost:9092` |

## Limpieza

```bash
docker compose down        # detiene contenedores (mantiene volúmenes)
docker compose down -v     # detiene y elimina volúmenes
```

Ficheros que se mantienen fuera del control de versiones funcional:

- runtime de Airflow: `airflow/airflow.cfg`, `airflow/airflow.db`, `airflow/webserver_config.py`, `airflow/logs/`
- artefactos generados: `artifacts/reports/*`, `artifacts/normalized/*`
- documentación local: `memoria-latex/`
