"""
Paquete ``pipeline`` — Pipeline de ingestión de datos de sensores.

Módulos:
    config        Constantes y variables de entorno del pipeline.
    utils         Helpers compartidos (dirs, timestamps, JSON).
    ingest        Tarea 1: lectura e inspección del CSV de entrada.
    kafka_ops     Tarea 2: publicación en Kafka y registro del conector HDFS.
    hdfs_ops      Tareas 3-4: espera, verificación y lectura de ficheros HDFS.
    normalize     Tarea 5: transformación y normalización de registros.
    postgres_ops  Tareas 6-7: creación de tabla y carga en PostgreSQL.
    analytics     Tarea 8: ejecución de consultas analíticas.
    results       Tarea 9: persistencia del resumen final.
"""
