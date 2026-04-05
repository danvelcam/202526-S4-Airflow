"""
Tarea 8 — Ejecución de consultas analíticas sobre PostgreSQL.

Responsabilidades:
  - Leer y parsear las consultas SQL nombradas del fichero ``analytics_queries.sql``.
  - Ejecutar cada consulta contra la tabla de sensor readings.
  - Serializar los resultados en un formato JSON portable para su inclusión
    en el resumen final del pipeline.

Las consultas se definen en ``sql/analytics_queries.sql`` con el formato:

    -- name: nombre_consulta
    SELECT ...;

El marcador ``{{TABLE_NAME}}`` en el SQL se sustituye por el nombre real
de la tabla en tiempo de ejecución, lo que permite reutilizar el mismo
fichero SQL con distintos entornos o tablas.

Artefacto generado: artifacts/reports/analytics_results.json
"""

from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline.config import ANALYTICS_SQL_PATH, LOGGER, POSTGRES_CONN_ID, REPORTS_DIR, TABLE_NAME
from pipeline.utils import json_dump, utc_now


def _load_named_queries() -> list[tuple[str, str]]:
    """
    Lee y parsea las consultas SQL nombradas del fichero de analytics.

    El formato esperado es::

        -- name: nombre_consulta
        SELECT col1, col2
        FROM {{TABLE_NAME}}
        WHERE ...;

        -- name: otra_consulta
        ...

    Returns:
        Lista de tuplas ``(nombre, sql)`` con las consultas no vacías,
        en el mismo orden en que aparecen en el fichero.
    """
    queries: list[tuple[str, str]] = []
    current_name = None
    current_lines: list[str] = []

    for raw_line in ANALYTICS_SQL_PATH.read_text(encoding="utf-8").splitlines():
        if raw_line.startswith("-- name:"):
            if current_name and current_lines:
                queries.append((current_name, "\n".join(current_lines).strip()))
            current_name = raw_line.split(":", 1)[1].strip()
            current_lines = []
        else:
            current_lines.append(raw_line.replace("{{TABLE_NAME}}", TABLE_NAME))

    if current_name and current_lines:
        queries.append((current_name, "\n".join(current_lines).strip()))

    return [(name, query) for name, query in queries if query]


def run_analytics_queries() -> dict[str, Any]:
    """
    Tarea Airflow 8/9 — Ejecuta las consultas analíticas sobre la tabla de sensores.

    Carga todas las consultas definidas en ``sql/analytics_queries.sql``,
    las ejecuta secuencialmente y serializa sus resultados. Las filas de
    tipo ``Decimal`` o ``date`` se convierten automáticamente a string
    mediante el ``default=str`` del serializador JSON.

    Returns:
        Diccionario con el timestamp de ejecución, número de consultas
        y los resultados completos de cada una (columnas + filas).
    """
    queries = _load_named_queries()
    LOGGER.info(
        "[8/9] consultas_analiticas | Ejecutando %d consultas sobre tabla '%s'",
        len(queries), TABLE_NAME,
    )
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    connection = hook.get_conn()
    results = []

    try:
        with connection.cursor() as cursor:
            for name, query in queries:
                cursor.execute(query)
                columns = [description[0] for description in cursor.description]
                rows = cursor.fetchall()
                serialized_rows = [
                    {column: value for column, value in zip(columns, row)}
                    for row in rows
                ]
                LOGGER.info(
                    "[8/9] consultas_analiticas | '%s': %d filas devueltas",
                    name, len(serialized_rows),
                )
                results.append(
                    {
                        "name": name,
                        "columns": columns,
                        "rows": serialized_rows,
                        "row_count": len(serialized_rows),
                    }
                )
    finally:
        connection.close()

    LOGGER.info("[8/9] consultas_analiticas | Todas las consultas completadas")
    analytics = {
        "executed_at": utc_now().isoformat(),
        "query_count": len(results),
        "queries": results,
    }
    json_dump(analytics, REPORTS_DIR / "analytics_results.json")
    return analytics
