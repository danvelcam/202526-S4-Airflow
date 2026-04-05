-- Pipeline de sensores — Consultas analíticas
-- Dataset: home_temperature_and_humidity_smoothed_filled.csv
-- Ubicaciones: salon, chambre, bureau, exterieur (Estrasburgo, Francia)
-- Periodo: varios meses | Frecuencia: 15 minutos | ~8137 timestamps × 4 ubicaciones
--
-- Formato de consultas nombradas: -- name: <identificador>
-- El marcador {{TABLE_NAME}} se sustituye en tiempo de ejecución.

-- name: avg_by_location
-- Media de temperatura y humedad por ubicación, ordenada de más a menos calurosa.
-- Permite comparar el microclima de cada estancia e identificar cuáles requieren
-- mayor atención en climatización.
SELECT
    location,
    ROUND(AVG(temperature_c)::numeric, 2)  AS avg_temperature_c,
    ROUND(AVG(humidity_pct)::numeric, 2)   AS avg_humidity_pct,
    COUNT(*)                               AS readings
FROM {{TABLE_NAME}}
GROUP BY location
ORDER BY avg_temperature_c DESC;

-- name: daily_temperature_extremes
-- Extremos diarios de temperatura para el conjunto de sensores interiores
-- (excluye exterior para centrarse en el ambiente habitable).
-- Útil para detectar días con condiciones térmicas anómalas.
SELECT
    DATE(event_ts)                              AS day,
    ROUND(MIN(temperature_c)::numeric, 2)       AS min_temperature_c,
    ROUND(AVG(temperature_c)::numeric, 2)       AS avg_temperature_c,
    ROUND(MAX(temperature_c)::numeric, 2)       AS max_temperature_c,
    COUNT(*)                                    AS readings
FROM {{TABLE_NAME}}
WHERE location != 'exterieur'
GROUP BY DATE(event_ts)
ORDER BY day;

-- name: hottest_sensors
-- Sensores con picos de temperatura más altos.
-- Identifica las estancias donde la temperatura alcanza valores más extremos,
-- útil para priorizar mejoras en aislamiento o ventilación.
SELECT
    sensor_id,
    location,
    ROUND(MAX(temperature_c)::numeric, 2)  AS max_temperature_c,
    ROUND(AVG(temperature_c)::numeric, 2)  AS avg_temperature_c,
    COUNT(*)                               AS readings
FROM {{TABLE_NAME}}
GROUP BY sensor_id, location
ORDER BY max_temperature_c DESC;

-- name: humidity_alert_locations
-- Conteo de lecturas con humedad crítica (>70 % o <30 %) por ubicación.
-- La humedad alta favorece el moho; la baja reseca el ambiente y las mucosas.
-- Permite identificar estancias que requieren deshumidificador o humidificador.
SELECT
    location,
    COUNT(*) FILTER (WHERE humidity_pct > 70)  AS humid_events,
    COUNT(*) FILTER (WHERE humidity_pct < 30)  AS dry_events,
    ROUND(AVG(humidity_pct)::numeric, 2)        AS avg_humidity_pct
FROM {{TABLE_NAME}}
GROUP BY location
ORDER BY humid_events DESC, dry_events DESC;

-- name: comfort_share
-- Porcentaje de lecturas interiores dentro del rango de confort térmico
-- (18–26 °C y 30–60 % de humedad relativa, según norma ISO 7730).
-- KPI global de calidad ambiental del hogar/instalación.
SELECT
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE temperature_c BETWEEN 18 AND 26
              AND humidity_pct  BETWEEN 30 AND 60
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS comfort_pct,
    COUNT(*) AS total_readings
FROM {{TABLE_NAME}}
WHERE location != 'exterieur';

-- name: temperatura_por_hora
-- Perfil horario de temperatura media por ubicación interior.
-- Revela los tramos del día con mayor carga térmica, permitiendo optimizar
-- la programación de sistemas de climatización o ventilación nocturna.
SELECT
    EXTRACT(HOUR FROM event_ts)::int          AS hora,
    location,
    ROUND(AVG(temperature_c)::numeric, 2)     AS avg_temperature_c,
    ROUND(MIN(temperature_c)::numeric, 2)     AS min_temperature_c,
    ROUND(MAX(temperature_c)::numeric, 2)     AS max_temperature_c,
    COUNT(*)                                  AS readings
FROM {{TABLE_NAME}}
WHERE location != 'exterieur'
GROUP BY hora, location
ORDER BY hora, location;

-- name: variabilidad_por_sensor
-- Desviación típica de temperatura y humedad por sensor.
-- Alta variabilidad indica estancias con condiciones inestables: corrientes
-- de aire, equipos que generan calor (PCs, cocina) o exposición solar directa.
SELECT
    sensor_id,
    location,
    ROUND(STDDEV(temperature_c)::numeric, 3)  AS stddev_temperature_c,
    ROUND(STDDEV(humidity_pct)::numeric, 3)   AS stddev_humidity_pct,
    ROUND(AVG(temperature_c)::numeric, 2)     AS avg_temperature_c,
    COUNT(*)                                  AS readings
FROM {{TABLE_NAME}}
GROUP BY sensor_id, location
ORDER BY stddev_temperature_c DESC NULLS LAST;

-- name: distribucion_bandas
-- Distribución de lecturas por banda de temperatura y humedad.
-- Ofrece una visión global del estado ambiental: qué porcentaje del tiempo
-- las condiciones son frías, cálidas, secas o húmedas en el conjunto.
SELECT
    temperature_band,
    humidity_band,
    COUNT(*)                                                            AS lecturas,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)                 AS pct_total
FROM {{TABLE_NAME}}
GROUP BY temperature_band, humidity_band
ORDER BY lecturas DESC;

-- name: riesgo_combinado_por_ubicacion
-- Score de riesgo ambiental compuesto por ubicación (0–100).
-- Combina tres factores ponderados:
--   40 % → lecturas con temperatura > 28 °C (umbral interior para vivienda)
--   40 % → lecturas con humedad > 70 % o < 30 % (riesgo de condensación/sequedad)
--   20 % → amplitud térmica (max − min), normalizada a 0–100
-- Prioriza intervenciones: deshumidificación, aislamiento, ventilación.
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
FROM {{TABLE_NAME}}
GROUP BY location
ORDER BY score_riesgo DESC;

-- name: evolucion_temperatura_por_sensor
-- Variación entre la primera y la última lectura de cada sensor.
-- Detecta tendencias de calentamiento o enfriamiento progresivo a lo largo
-- del periodo monitorizado: útil para evaluar el impacto de medidas tomadas
-- (instalación de A/C, mejora de aislamiento, cambio estacional).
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
    FROM {{TABLE_NAME}}
    WINDOW w AS (
        PARTITION BY sensor_id
        ORDER BY event_ts
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
) ranked
WHERE rn = 1
ORDER BY ABS(ultima_temp - primera_temp) DESC;
