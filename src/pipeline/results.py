"""
Tarea 9 — Persistencia del resumen final del pipeline.

Responsabilidades:
  - Agregar los metadatos de todas las tareas anteriores vía XCom.
  - Generar un resumen JSON con las métricas clave del pipeline.
  - Generar un resumen Markdown legible con las conclusiones analíticas,
    pensado para ser adjuntado como evidencia en la entrega.

El resumen incluye la traza completa: filas del CSV origen → ficheros
en HDFS → filas cargadas en PostgreSQL, facilitando la detección de
pérdida de datos en cualquier etapa.

Artefactos generados:
  - artifacts/reports/pipeline_summary.json
  - artifacts/reports/analytics_summary.md
"""

from typing import Any

from pipeline.config import LOGGER, REPORTS_DIR
from pipeline.utils import json_dump, utc_now


def _build_summary_markdown(analytics: dict[str, Any], load_result: dict[str, Any]) -> str:
    """
    Genera un resumen Markdown de los resultados analíticos del pipeline.

    Extrae las conclusiones principales de las 10 consultas ejecutadas
    y las presenta en formato legible para adjuntar como evidencia de entrega.

    Args:
        analytics:   Resultado de ``run_analytics_queries`` (vía XCom).
        load_result: Resultado de ``load_normalized_csv_to_postgres`` (vía XCom).

    Returns:
        Cadena de texto en formato Markdown lista para escribir a fichero.
    """
    qm = {q["name"]: q["rows"] for q in analytics["queries"]}

    lines = [
        "# Resumen Analitico del Pipeline",
        "",
        f"- **Filas cargadas en PostgreSQL:** {load_result['loaded_rows']}",
        f"- **Consultas ejecutadas:** {analytics['query_count']}",
        "",
        "## Conclusiones por consulta",
        "",
    ]

    # 1. avg_by_location
    top_loc = (qm.get("avg_by_location") or [{}])[0]
    if top_loc:
        lines.append(
            f"- **Temperatura media por ubicacion:** la mas calurosa es "
            f"*{top_loc.get('location', 'N/D')}* con "
            f"{top_loc.get('avg_temperature_c', 'N/D')} °C de media."
        )

    # 2. daily_temperature_extremes
    daily = qm.get("daily_temperature_extremes") or []
    if daily:
        max_day = max(daily, key=lambda r: r.get("max_temperature_c", 0))
        lines.append(
            f"- **Extremos diarios:** el dia con temperatura maxima mas alta fue "
            f"{max_day.get('day', 'N/D')} con {max_day.get('max_temperature_c', 'N/D')} °C."
        )

    # 3. hottest_sensors
    top_sensor = (qm.get("hottest_sensors") or [{}])[0]
    if top_sensor:
        lines.append(
            f"- **Sensor con picos mas altos:** *{top_sensor.get('sensor_id', 'N/D')}* "
            f"con una maxima registrada de {top_sensor.get('max_temperature_c', 'N/D')} °C."
        )

    # 4. humidity_alert_locations
    humid = qm.get("humidity_alert_locations") or []
    if humid:
        worst = humid[0]
        lines.append(
            f"- **Alertas de humedad:** *{worst.get('location', 'N/D')}* acumula "
            f"{worst.get('humid_events', 'N/D')} lecturas por encima del 70 % de humedad."
        )

    # 5. comfort_share
    comfort = (qm.get("comfort_share") or [{}])[0]
    if comfort:
        lines.append(
            f"- **Confort ISO 7730:** el {comfort.get('comfort_pct', 'N/D')} % de las "
            f"lecturas interiores se encuentran en el rango de confort (18-26 °C, 30-60 %)."
        )

    # 6. temperatura_por_hora
    hourly = qm.get("temperatura_por_hora") or []
    if hourly:
        peak = max(hourly, key=lambda r: r.get("avg_temperature_c", 0))
        lines.append(
            f"- **Perfil horario:** la hora con mayor temperatura media en interiores es "
            f"las {peak.get('hora', 'N/D')}h en *{peak.get('location', 'N/D')}* "
            f"({peak.get('avg_temperature_c', 'N/D')} °C)."
        )

    # 7. variabilidad_por_sensor
    variab = qm.get("variabilidad_por_sensor") or []
    if variab:
        most_var = variab[0]
        lines.append(
            f"- **Mayor variabilidad termica:** *{most_var.get('sensor_id', 'N/D')}* "
            f"con desviacion tipica de {most_var.get('stddev_temperature_c', 'N/D')} °C."
        )

    # 8. distribucion_bandas
    bandas = qm.get("distribucion_bandas") or []
    if bandas:
        top_banda = bandas[0]
        lines.append(
            f"- **Banda predominante:** temperatura *{top_banda.get('temperature_band', 'N/D')}* "
            f"/ humedad *{top_banda.get('humidity_band', 'N/D')}* con el "
            f"{top_banda.get('pct_total', 'N/D')} % de todas las lecturas."
        )

    # 9. riesgo_combinado_por_ubicacion
    riesgo = qm.get("riesgo_combinado_por_ubicacion") or []
    if riesgo:
        worst_risk = riesgo[0]
        lines.append(
            f"- **Score de riesgo ambiental:** *{worst_risk.get('location', 'N/D')}* "
            f"obtiene la puntuacion mas alta ({worst_risk.get('score_riesgo', 'N/D')} / 100), "
            f"con {worst_risk.get('pct_temp_alta', 'N/D')} % de lecturas sobre 28 °C."
        )

    # 10. evolucion_temperatura_por_sensor
    evol = qm.get("evolucion_temperatura_por_sensor") or []
    if evol:
        max_var = max(evol, key=lambda r: abs(float(r.get("variacion_c", 0) or 0)))
        sign = "+" if float(max_var.get("variacion_c", 0) or 0) >= 0 else ""
        lines.append(
            f"- **Evolucion temporal:** *{max_var.get('sensor_id', 'N/D')}* registro la "
            f"mayor variacion: {sign}{max_var.get('variacion_c', 'N/D')} °C en "
            f"{max_var.get('dias_monitorizados', 'N/D')} dias monitorizados."
        )

    lines.extend(
        [
            "",
            "## Artefactos generados",
            "",
            "- `artifacts/reports/source_profile.json`",
            "- `artifacts/reports/hdfs_inventory.json`",
            "- `artifacts/reports/analytics_results.json`",
            "- `artifacts/normalized/sensor_readings_normalized.csv`",
        ]
    )
    return "\n".join(lines) + "\n"


def persist_pipeline_results(ti=None) -> dict[str, Any]:
    """
    Tarea Airflow 9/9 — Persiste el resumen completo del pipeline.

    Recoge los resultados de todas las tareas anteriores vía XCom y
    genera dos artefactos finales:
    - ``pipeline_summary.json``: métricas del flujo completo.
    - ``analytics_summary.md``: conclusiones en formato Markdown.

    El resumen JSON incluye la traza de datos de extremo a extremo:
    ``source_rows → hdfs_files → loaded_rows``, lo que permite detectar
    pérdidas de datos en cualquier etapa del pipeline.

    Returns:
        Diccionario con las métricas de resumen del pipeline.
    """
    analytics = ti.xcom_pull(task_ids="ejecutar_consultas_analiticas")
    load_result = ti.xcom_pull(task_ids="cargar_datos_postgres")
    source_profile = ti.xcom_pull(task_ids="leer_csv")
    hdfs_inventory = ti.xcom_pull(task_ids="verificar_archivos_hdfs")

    LOGGER.info(
        "[9/9] guardar_logs | Resumen final: %d filas CSV -> %d ficheros HDFS -> %d filas en PostgreSQL",
        source_profile["row_count"], hdfs_inventory["file_count"], load_result["loaded_rows"],
    )

    summary = {
        "generated_at": utc_now().isoformat(),
        "source_file": source_profile["file_name"],
        "source_rows": source_profile["row_count"],
        "hdfs_files": hdfs_inventory["file_count"],
        "loaded_rows": load_result["loaded_rows"],
        "query_count": analytics["query_count"],
    }
    json_dump(summary, REPORTS_DIR / "pipeline_summary.json")
    (REPORTS_DIR / "analytics_summary.md").write_text(
        _build_summary_markdown(analytics, load_result),
        encoding="utf-8",
    )

    return summary
