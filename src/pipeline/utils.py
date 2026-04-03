"""
Utilidades compartidas del pipeline.

Funciones auxiliares de bajo nivel usadas por varios módulos:
creación de directorios, timestamps UTC, normalización de nombres
de columna y serialización de artefactos JSON.
"""

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pipeline.config import NORMALIZED_DIR, REPORTS_DIR


def ensure_runtime_dirs() -> None:
    """Crea los directorios de artefactos si no existen."""
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    NORMALIZED_DIR.mkdir(parents=True, exist_ok=True)


def utc_now() -> datetime:
    """Devuelve el instante actual en UTC con información de zona horaria."""
    return datetime.now(timezone.utc)


def normalize_header(value: str) -> str:
    """
    Convierte un nombre de columna a snake_case minúsculo.

    Ejemplo: 'Temperature (°C)' -> 'temperature_c'
    """
    normalized = re.sub(r"[^a-z0-9]+", "_", value.strip().lower())
    normalized = re.sub(r"_+", "_", normalized).strip("_")
    return normalized


def json_dump(data: Any, path: Path) -> None:
    """Serializa *data* como JSON con indentación y lo escribe en *path*."""
    path.write_text(
        json.dumps(data, indent=2, ensure_ascii=True, default=str),
        encoding="utf-8",
    )
