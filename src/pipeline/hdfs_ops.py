"""
Tareas 3 y 4 — Espera, verificación y lectura de ficheros en HDFS.

Responsabilidades:
  - Esperar a que el conector Kafka Connect haya escrito todos los mensajes
    en HDFS antes de continuar (con polling y timeout configurable).
  - Verificar que los ficheros existen y calcular el volumen total.
  - Proporcionar acceso a los ficheros HDFS vía la API WebHDFS.

Estrategia de espera (tarea 3):
  Con ``flush.size=N``, el conector escribe un fichero cada N mensajes.
  El número de ficheros esperado es ``ceil(mensajes / flush.size)``.
  El último batch parcial (< N mensajes) solo se escribe cuando expira
  ``rotate.interval.ms``. La tarea 3 espera estabilidad del recuento de
  ficheros; la tarea 4 espera activamente el último fichero parcial si
  todavía no ha aparecido al arrancar.

Artefactos generados:
  - artifacts/reports/hdfs_wait.json
  - artifacts/reports/hdfs_inventory.json
"""

import json
import time
from typing import Any
from urllib.parse import quote

import requests

import math

from pipeline.config import (
    CONNECT_URL,
    CONNECTOR_NAME,
    HDFS_FLUSH_SIZE,
    HDFS_ROTATE_GRACE_SECONDS,
    HDFS_TOPICS_DIR,
    HDFS_WEB_URL,
    LOGGER,
    REPORTS_DIR,
    WAIT_POLL_SECONDS,
    WAIT_TIMEOUT_SECONDS,
)
from pipeline.utils import json_dump, utc_now


def _quote_hdfs_path(path: str) -> str:
    """Codifica un path HDFS para usarlo de forma segura en una URL."""
    safe_path = path if path.startswith("/") else f"/{path}"
    return quote(safe_path, safe="/")


def _webhdfs_request(path: str, operation: str, **kwargs) -> requests.Response:
    """
    Realiza una petición GET a la API WebHDFS.

    Args:
        path: Ruta HDFS (p.ej. ``/data/sensors/raw``).
        operation: Operación WebHDFS (``LISTSTATUS``, ``OPEN``, etc.).
        **kwargs: Parámetros adicionales para ``requests.get``.

    Returns:
        Objeto ``Response`` con el cuerpo de la respuesta.

    Raises:
        requests.HTTPError: Si el servidor devuelve un código de error HTTP.
    """
    encoded_path = _quote_hdfs_path(path)
    params = kwargs.pop("params", {})
    params["op"] = operation
    response = requests.get(
        f"{HDFS_WEB_URL}/webhdfs/v1{encoded_path}",
        params=params,
        timeout=20,
        allow_redirects=True,
        **kwargs,
    )
    response.raise_for_status()
    return response


def cleanup_hdfs_topic_dir(topic_path: str) -> None:
    """
    Borra recursivamente el directorio del topic en HDFS.

    Permite que cada ejecución del pipeline empiece con HDFS limpio, sin
    ficheros de runs anteriores que contaminarían la normalización.
    Si el directorio no existe, lo ignora silenciosamente.

    Args:
        topic_path: Ruta HDFS del topic (p.ej. ``/data/sensors/raw/sensor_readings``).
    """
    encoded_path = _quote_hdfs_path(topic_path)
    url = f"{HDFS_WEB_URL}/webhdfs/v1{encoded_path}"
    try:
        response = requests.delete(url, params={"op": "DELETE", "recursive": "true"}, timeout=15)
        if response.status_code == 200:
            deleted = response.json().get("boolean", False)
            if deleted:
                LOGGER.info("[2/9] kafka_setup | Directorio HDFS %s eliminado (arranque limpio)", topic_path)
            else:
                LOGGER.info("[2/9] kafka_setup | Directorio HDFS %s no existia (arranque limpio)", topic_path)
        elif response.status_code == 404:
            LOGGER.info("[2/9] kafka_setup | Directorio HDFS %s no existia (arranque limpio)", topic_path)
        else:
            LOGGER.warning(
                "[2/9] kafka_setup | No se pudo limpiar %s: HTTP %s", topic_path, response.status_code
            )
    except Exception as exc:
        LOGGER.warning("[2/9] kafka_setup | Error al limpiar directorio HDFS: %s", exc)


def _list_hdfs_files(path: str) -> list[dict[str, Any]]:
    """
    Lista recursivamente todos los ficheros bajo *path* en HDFS.

    Devuelve una lista de diccionarios con ``path``, ``length`` y
    ``modification_time`` de cada fichero. Si el directorio no existe
    devuelve una lista vacía en lugar de lanzar una excepción.
    """
    try:
        response = _webhdfs_request(path, "LISTSTATUS")
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            return []
        raise

    file_statuses = response.json()["FileStatuses"]["FileStatus"]
    files: list[dict[str, Any]] = []
    for status in file_statuses:
        full_path = f"{path.rstrip('/')}/{status['pathSuffix']}"
        if status["type"] == "DIRECTORY":
            files.extend(_list_hdfs_files(full_path))
        elif status["type"] == "FILE":
            files.append(
                {
                    "path": full_path,
                    "length": status["length"],
                    "modification_time": status["modificationTime"],
                }
            )
    return files


def _read_hdfs_text(path: str) -> str:
    """Descarga y devuelve el contenido de un fichero HDFS como texto."""
    response = _webhdfs_request(path, "OPEN")
    return response.text


def load_hdfs_records(file_paths: list[str]) -> list[dict[str, Any]]:
    """
    Lee y parsea todos los ficheros JSON Line de HDFS indicados.

    Cada fichero contiene una o más líneas JSON (una por mensaje Kafka).
    Las líneas vacías se ignoran.

    Returns:
        Lista de diccionarios parseados de todas las líneas de todos los ficheros.
    """
    records: list[dict[str, Any]] = []
    for file_path in file_paths:
        file_text = _read_hdfs_text(file_path)
        for line in file_text.splitlines():
            line = line.strip()
            if not line:
                continue
            records.append(json.loads(line))
    return records


def wait_for_hdfs_sink(ti=None) -> dict[str, Any]:
    """
    Tarea Airflow 3/9 — Espera a que el conector termine de escribir en HDFS.

    Estrategia de espera por estabilización de recuento de ficheros:
    Con ``flush.size > 1`` el número de ficheros en HDFS es menor que el de
    mensajes publicados, por lo que no se puede usar ``ficheros >= mensajes``
    como condición de salida. En su lugar se espera a que el recuento de
    ficheros deje de crecer durante dos polls consecutivos, lo que indica
    que el conector ha completado todas las rotaciones pendientes.

    El algoritmo es:
    1. Esperar a que el conector esté ``RUNNING`` y haya al menos un fichero.
    2. Una vez hay ficheros, esperar a que el recuento sea estable (igual en
       dos polls consecutivos) después de dejar pasar el ``rotate.interval.ms``
       del conector (10 s por defecto) para asegurar la rotación final.

    Raises:
        TimeoutError: Si no se alcanza la condición en ``WAIT_TIMEOUT_SECONDS``.
    """
    publication = ti.xcom_pull(task_ids="publicar_mensajes_kafka")
    topic_path = f"{HDFS_TOPICS_DIR}/{publication['topic']}"
    rows_published = publication.get("rows_published", 0)
    deadline = time.time() + WAIT_TIMEOUT_SECONDS
    last_error = "sin comprobar"
    prev_file_count = -1

    LOGGER.info(
        "[3/9] esperar_hdfs | Esperando escritura en HDFS (ruta: %s, mensajes: %d, timeout: %ds)",
        topic_path, rows_published, WAIT_TIMEOUT_SECONDS,
    )

    while time.time() < deadline:
        try:
            connector_status = requests.get(
                f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status",
                timeout=10,
            )
            connector_status.raise_for_status()
            connector_state = connector_status.json()["connector"]["state"]
            files = _list_hdfs_files(topic_path)
            file_count = len(files)

            LOGGER.info(
                "[3/9] esperar_hdfs | Conector: %s | Ficheros HDFS: %d (anterior: %d)",
                connector_state, file_count, prev_file_count,
            )

            if connector_state == "RUNNING" and file_count > 0 and file_count == prev_file_count:
                # El recuento es estable, pero puede haber un batch parcial en el buffer
                # del conector pendiente de rotar. Esperamos HDFS_ROTATE_GRACE_SECONDS
                # (>= rotate.interval.ms) y verificamos una última vez.
                LOGGER.info(
                    "[3/9] esperar_hdfs | Recuento estable en %d ficheros, "
                    "esperando rotacion final (%ds)...",
                    file_count, HDFS_ROTATE_GRACE_SECONDS,
                )
                time.sleep(HDFS_ROTATE_GRACE_SECONDS)
                files_final = _list_hdfs_files(topic_path)
                if len(files_final) > file_count:
                    LOGGER.info(
                        "[3/9] esperar_hdfs | Rotacion final detecto %d ficheros adicionales",
                        len(files_final) - file_count,
                    )
                    prev_file_count = len(files_final)
                    continue
                LOGGER.info(
                    "[3/9] esperar_hdfs | Escritura completada: %d ficheros confirmados",
                    len(files_final),
                )
                result = {
                    "topic_path": topic_path,
                    "connector_state": connector_state,
                    "file_count": len(files_final),
                    "rows_published": rows_published,
                    "wait_finished_at": utc_now().isoformat(),
                }
                json_dump(result, REPORTS_DIR / "hdfs_wait.json")
                return result

            prev_file_count = file_count
            last_error = f"connector_state={connector_state}, files={file_count}"
        except Exception as exc:
            last_error = str(exc)
            LOGGER.warning("[3/9] esperar_hdfs | Error en poll: %s", last_error)

        time.sleep(WAIT_POLL_SECONDS)

    raise TimeoutError(
        f"Kafka Connect no escribio en HDFS dentro de {WAIT_TIMEOUT_SECONDS}s. "
        f"Ultimo estado observado: {last_error}"
    )


def verify_hdfs_files(ti=None) -> dict[str, Any]:
    """
    Tarea Airflow 4/9 — Verifica la existencia y el volumen de ficheros en HDFS.

    Realiza un inventario completo del directorio del topic en HDFS y calcula
    el tamaño total en bytes.

    Espera activa del último batch parcial:
    Con ``flush.size=N``, el último batch puede tener menos de N mensajes y
    solo se escribe cuando expira ``rotate.interval.ms``. Si ``wait_for_hdfs_sink``
    terminó con un recuento inferior al mínimo esperado (ceil(messages / flush.size)),
    esta tarea espera hasta ``WAIT_TIMEOUT_SECONDS`` adicionales para que el
    conector complete la rotación del batch parcial.

    Returns:
        Diccionario con la ruta, recuento de ficheros, bytes totales y lista detallada.
    """
    wait_result = ti.xcom_pull(task_ids="esperar_escritura_hdfs")
    topic_path = wait_result["topic_path"]
    rows_published = wait_result.get("rows_published", 0)
    expected_min_files = math.ceil(rows_published / HDFS_FLUSH_SIZE)

    LOGGER.info(
        "[4/9] verificar_hdfs | Verificando ficheros en: %s (esperados: %d, flush.size=%d)",
        topic_path, expected_min_files, HDFS_FLUSH_SIZE,
    )

    files = _list_hdfs_files(topic_path)
    waited = 0

    while len(files) < expected_min_files and waited < WAIT_TIMEOUT_SECONDS:
        LOGGER.info(
            "[4/9] verificar_hdfs | %d/%d ficheros presentes, "
            "esperando rotacion del batch parcial (%ds adicionales)...",
            len(files), expected_min_files, WAIT_POLL_SECONDS,
        )
        time.sleep(WAIT_POLL_SECONDS)
        waited += WAIT_POLL_SECONDS
        files = _list_hdfs_files(topic_path)

    if len(files) < expected_min_files:
        LOGGER.warning(
            "[4/9] verificar_hdfs | Solo %d/%d ficheros tras %ds de espera adicional. "
            "El batch parcial puede no haberse rotado aun.",
            len(files), expected_min_files, waited,
        )
    elif waited > 0:
        LOGGER.info(
            "[4/9] verificar_hdfs | Batch parcial detectado y confirmado tras %ds adicionales.",
            waited,
        )

    if not files:
        raise FileNotFoundError(
            f"No se encontraron ficheros en HDFS bajo {topic_path}."
        )

    total_bytes = sum(file_info["length"] for file_info in files)
    LOGGER.info(
        "[4/9] verificar_hdfs | %d ficheros verificados | %.1f KB en HDFS",
        len(files), total_bytes / 1024,
    )

    inventory = {
        "topic_path": wait_result["topic_path"],
        "file_count": len(files),
        "total_bytes": total_bytes,
        "files": files,
        "verified_at": utc_now().isoformat(),
    }

    json_dump(inventory, REPORTS_DIR / "hdfs_inventory.json")
    return inventory
