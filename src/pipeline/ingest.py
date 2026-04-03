"""
Tarea 1 — Lectura e inspección del CSV de entrada.

Responsabilidades:
  - Localizar el fichero CSV en el directorio de entrada.
  - Perfilar su contenido: número de filas, cabeceras y muestra de datos.
  - Generar mensajes enriquecidos listos para publicar en Kafka.

Artefacto generado: artifacts/reports/source_profile.json
"""

import csv
import os
from pathlib import Path
from typing import Any

from pipeline.config import CSV_GLOB, INPUT_DIR, LOGGER, REPORTS_DIR
from pipeline.utils import ensure_runtime_dirs, json_dump, normalize_header, utc_now


def _discover_input_csv() -> Path:
    """
    Localiza el CSV de entrada.

    Primero comprueba la variable de entorno ``PIPELINE_INPUT_FILE``.
    Si no está definida, devuelve el primer fichero que coincida con
    ``PIPELINE_INPUT_GLOB`` dentro de ``INPUT_DIR``.

    Raises:
        FileNotFoundError: Si no se encuentra ningún CSV.
    """
    explicit_file = os.getenv("PIPELINE_INPUT_FILE")
    if explicit_file:
        explicit_path = Path(explicit_file)
        if not explicit_path.is_absolute():
            explicit_path = INPUT_DIR / explicit_path
        if explicit_path.exists():
            return explicit_path
        raise FileNotFoundError(f"No existe el CSV configurado: {explicit_path}")

    candidates = sorted(INPUT_DIR.glob(CSV_GLOB))
    if not candidates:
        raise FileNotFoundError(
            f"No se encontro ningun CSV en {INPUT_DIR} con el patron {CSV_GLOB}."
        )
    return candidates[0]


def _iter_csv_messages(csv_path: Path):
    """
    Genera mensajes Kafka a partir de cada fila del CSV.

    Cada mensaje incluye:
    - ``source_file``: nombre del fichero origen.
    - ``source_line``: número de línea (desde 2, para poder hacer upsert).
    - ``published_at``: timestamp ISO 8601 UTC del momento de publicación.
    - ``payload``: diccionario con los valores de la fila, con espacios recortados.

    Las filas completamente vacías se omiten silenciosamente.
    """
    published_at = utc_now().isoformat()
    with csv_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        if not reader.fieldnames:
            raise ValueError(f"El CSV {csv_path} no contiene cabeceras.")

        for line_number, row in enumerate(reader, start=2):
            cleaned_row = {
                key: value.strip() if isinstance(value, str) else value
                for key, value in row.items()
            }
            if not any(value not in ("", None) for value in cleaned_row.values()):
                continue

            yield {
                "source_file": csv_path.name,
                "source_line": line_number,
                "published_at": published_at,
                "payload": cleaned_row,
            }


def profile_input_csv() -> dict[str, Any]:
    """
    Tarea Airflow 1/9 — Lee y perfila el CSV de entrada.

    Lee el fichero CSV, cuenta sus filas, extrae las cabeceras y guarda
    una muestra de las tres primeras filas para facilitar la depuración.

    Returns:
        Diccionario con metadatos del CSV: ruta, nombre, número de filas,
        cabeceras originales y normalizadas, muestra y timestamp.
    """
    ensure_runtime_dirs()
    csv_path = _discover_input_csv()
    LOGGER.info("[1/9] leer_csv | Leyendo CSV: %s", csv_path)

    with csv_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        if not reader.fieldnames:
            raise ValueError(f"El CSV {csv_path} no contiene cabeceras.")

        sample_rows = []
        total_rows = 0
        for row in reader:
            total_rows += 1
            if len(sample_rows) < 3:
                sample_rows.append(row)
        headers = reader.fieldnames

    LOGGER.info("[1/9] leer_csv | %d filas leidas | columnas: %s", total_rows, list(headers))

    profile = {
        "csv_path": str(csv_path),
        "file_name": csv_path.name,
        "row_count": total_rows,
        "headers": headers,
        "normalized_headers": [normalize_header(value) for value in headers],
        "sample_rows": sample_rows,
        "profiled_at": utc_now().isoformat(),
    }

    json_dump(profile, REPORTS_DIR / "source_profile.json")
    LOGGER.info("[1/9] leer_csv | Perfil guardado en source_profile.json")
    return profile
