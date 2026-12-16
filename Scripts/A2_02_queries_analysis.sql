
--Query 1


SELECT
    vehicle_type,
    COUNT(*) AS cantidad
FROM vehicles
GROUP BY vehicle_type
ORDER BY cantidad DESC;

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    vehicle_type,
    COUNT(*) AS cantidad
FROM vehicles
GROUP BY vehicle_type
ORDER BY cantidad DESC;

--Query 2

SELECT
    first_name,
    last_name,
    license_number,
    license_expiry
FROM drivers
WHERE license_expiry < CURRENT_DATE + INTERVAL '30 days'
ORDER BY license_expiry;

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    first_name,
    last_name,
    license_number,
    license_expiry
FROM drivers
WHERE license_expiry < CURRENT_DATE + INTERVAL '30 days'
ORDER BY license_expiry;

--Query 3

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    status,
    COUNT(*) AS total_viajes
FROM trips
GROUP BY status;

-- Query 4
SELECT
    r.destination_city,
    COUNT(DISTINCT t.trip_id) AS total_viajes,
    COUNT(d.delivery_id) AS total_entregas,
    SUM(d.package_weight_kg) AS peso_total_kg
FROM routes r
INNER JOIN trips t ON r.route_id = t.route_id
INNER JOIN deliveries d ON t.trip_id = d.trip_id
WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '60 days'
GROUP BY r.destination_city
ORDER BY total_entregas DESC;


EXPLAIN (ANALYZE, BUFFERS)
SELECT
    r.destination_city,
    COUNT(DISTINCT t.trip_id) AS total_viajes,
    COUNT(d.delivery_id) AS total_entregas,
    SUM(d.package_weight_kg) AS peso_total_kg
FROM routes r
INNER JOIN trips t ON r.route_id = t.route_id
INNER JOIN deliveries d ON t.trip_id = d.trip_id
WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '60 days'
GROUP BY r.destination_city
ORDER BY total_entregas DESC;

SELECT
    tablename,
    indexname,
    indexdef
FROM pg_indexes
WHERE schemaname = 'public'
ORDER BY tablename, indexname;

--Query 6

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    dr.driver_id,
    dr.first_name || ' ' || dr.last_name AS conductor,
    COUNT(DISTINCT t.trip_id) AS total_viajes,
    COUNT(d.delivery_id) AS total_entregas,
    ROUND(
        COUNT(d.delivery_id)::NUMERIC /
        NULLIF(COUNT(DISTINCT t.trip_id), 0), 2
    ) AS promedio_entregas_por_viaje,
    ROUND(COUNT(d.delivery_id)::NUMERIC / 180, 2)
        AS promedio_entregas_diarias
FROM drivers dr
INNER JOIN trips t ON dr.driver_id = t.driver_id
INNER JOIN deliveries d ON t.trip_id = d.trip_id
WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '6 months'
    AND t.status = 'completed'
GROUP BY dr.driver_id, dr.first_name, dr.last_name
HAVING COUNT(DISTINCT t.trip_id) >= 10
ORDER BY promedio_entregas_por_viaje DESC;

--Query 8

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    TO_CHAR(d.scheduled_datetime, 'Day') AS dia_semana,
    EXTRACT(DOW FROM d.scheduled_datetime) AS num_dia,
    COUNT(*) AS total_entregas,
    COUNT(
        CASE
            WHEN d.delivered_datetime >
                 d.scheduled_datetime + INTERVAL '30 minutes'
            THEN 1
        END
    ) AS entregas_retrasadas,
    ROUND(
        100.0 * COUNT(
            CASE
                WHEN d.delivered_datetime >
                     d.scheduled_datetime + INTERVAL '30 minutes'
                THEN 1
            END
        ) / COUNT(*), 2
    ) AS porcentaje_retrasos,
    AVG(
        EXTRACT(EPOCH FROM (
            d.delivered_datetime - d.scheduled_datetime
        )) / 60
    ) AS minutos_promedio_diferencia
FROM deliveries d
WHERE d.delivery_status = 'delivered'
    AND d.scheduled_datetime >= CURRENT_DATE - INTERVAL '90 days'
GROUP BY dia_semana, num_dia
ORDER BY num_dia;

--Query 10

EXPLAIN (ANALYZE, BUFFERS)
WITH conductor_metricas AS (
    SELECT
        d.driver_id,
        d.first_name || ' ' || d.last_name AS nombre,
        COUNT(DISTINCT t.trip_id) AS viajes,
        COUNT(DISTINCT del.delivery_id) AS entregas,
        AVG(t.fuel_consumed_liters / NULLIF(r.distance_km, 0)) * 100 AS consumo_100km,
        COUNT(
            CASE
                WHEN del.delivered_datetime <= del.scheduled_datetime
                THEN 1
            END
        )::NUMERIC /
        NULLIF(COUNT(del.delivery_id), 0) * 100 AS puntualidad_pct
    FROM drivers d
    JOIN trips t ON d.driver_id = t.driver_id
    JOIN routes r ON t.route_id = r.route_id
    LEFT JOIN deliveries del ON t.trip_id = del.trip_id
    WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '3 months'
    GROUP BY d.driver_id, d.first_name, d.last_name
    HAVING COUNT(DISTINCT t.trip_id) >= 20
)
SELECT
    nombre,
    viajes,
    entregas,
    ROUND(consumo_100km, 2) AS consumo_100km,
    ROUND(puntualidad_pct, 2) AS puntualidad_pct,
    RANK() OVER (ORDER BY puntualidad_pct DESC) AS rank_puntualidad,
    RANK() OVER (ORDER BY consumo_100km ASC) AS rank_eficiencia,
    RANK() OVER (ORDER BY entregas DESC) AS rank_productividad,
    (
        RANK() OVER (ORDER BY puntualidad_pct DESC) +
        RANK() OVER (ORDER BY consumo_100km ASC) +
        RANK() OVER (ORDER BY entregas DESC)
    ) / 3.0 AS score_promedio
FROM conductor_metricas
ORDER BY score_promedio ASC
LIMIT 20;

--Query 11

EXPLAIN (ANALYZE, BUFFERS)
WITH viajes_mensuales AS (
    SELECT
        DATE_TRUNC('month', departure_datetime) AS mes,
        COUNT(*) AS total_viajes,
        SUM(total_weight_kg) AS peso_total,
        AVG(fuel_consumed_liters) AS combustible_promedio
    FROM trips
    WHERE status = 'completed'
    GROUP BY DATE_TRUNC('month', departure_datetime)
)
SELECT
    TO_CHAR(mes, 'YYYY-MM') AS periodo,
    total_viajes,
    LAG(total_viajes, 1) OVER (ORDER BY mes) AS viajes_mes_anterior,
    LEAD(total_viajes, 1) OVER (ORDER BY mes) AS viajes_mes_siguiente,
    total_viajes - LAG(total_viajes, 1) OVER (ORDER BY mes) AS cambio_absoluto,
    ROUND(
        (total_viajes - LAG(total_viajes, 1) OVER (ORDER BY mes))::NUMERIC /
        NULLIF(LAG(total_viajes, 1) OVER (ORDER BY mes), 0) * 100, 2
    ) AS cambio_porcentual,
    ROUND(peso_total / 1000, 2) AS toneladas_transportadas,
    ROUND(combustible_promedio, 2) AS combustible_promedio_viaje,
    AVG(total_viajes) OVER (
        ORDER BY mes ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    ) AS promedio_movil_3m
FROM viajes_mensuales
ORDER BY mes DESC
LIMIT 12;

--Indices A2-03_optimization_indexes
--Indice idx_trips_composite_joins //  Query 6, query 11


CREATE INDEX idx_trips_composite_joins
ON trips (
    vehicle_id,
    driver_id,
    route_id,
    departure_datetime
)
WHERE status = 'completed';

ANALYZE trips;

-- indice idx_deliveries_scheduled_datetime // Query 8

CREATE INDEX idx_deliveries_scheduled_datetime
ON deliveries (scheduled_datetime, delivery_status)
WHERE delivery_status = 'delivered';

ANALYZE deliveries;

-- indice idx_maintenance_vehicle_cost // Query 9

CREATE INDEX idx_maintenance_vehicle_cost
ON maintenance (vehicle_id, cost);

ANALYZE maintenance;

-- indice idx_drivers_status_license // Query 2



CREATE INDEX idx_drivers_status_license
ON drivers (status, license_expiry)
WHERE status = 'active';

ANALYZE drivers;

-- Indice idx_routes_metrics // Query 4

CREATE INDEX idx_routes_metrics
ON routes (route_id, distance_km, destination_city);

ANALYZE routes;

--Selectividad para indices extra
-- 1. Selectividad de las licencias
SELECT
    COUNT(*) AS total_conductores,
    COUNT(*) FILTER (
        WHERE license_expiry < CURRENT_DATE + INTERVAL '30 days'
    ) AS licencias_proximas,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE license_expiry < CURRENT_DATE + INTERVAL '30 days'
        ) / COUNT(*), 2
    ) AS porcentaje_filtrado
FROM drivers;

-- 2. Distribución de estados de las entregas
SELECT
    delivery_status,
    COUNT(*) AS cantidad,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)
        AS porcentaje
FROM deliveries
GROUP BY delivery_status
ORDER BY cantidad DESC;

-- 3. Selectividad del filtro temporal de entregas
SELECT
    COUNT(*) AS total_entregas,
    COUNT(*) FILTER (
        WHERE scheduled_datetime >= CURRENT_DATE - INTERVAL '90 days'
    ) AS entregas_ultimos_90_dias,
    COUNT(*) FILTER (
        WHERE delivery_status = 'delivered'
          AND scheduled_datetime >= CURRENT_DATE - INTERVAL '90 days'
    ) AS entregas_filtradas,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE delivery_status = 'delivered'
              AND scheduled_datetime >= CURRENT_DATE - INTERVAL '90 days'
        ) / COUNT(*), 2
    ) AS porcentaje_filtrado
FROM deliveries;

-- 4. Distribución de estados de los viajes
SELECT
    status,
    COUNT(*) AS cantidad,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)
        AS porcentaje
FROM trips
GROUP BY status
ORDER BY cantidad DESC;

-- 5. Selectividad temporal de los viajes
SELECT
    COUNT(*) AS total_viajes,
    COUNT(*) FILTER (
        WHERE departure_datetime >= CURRENT_DATE - INTERVAL '6 months'
    ) AS viajes_ultimos_6_meses,
    COUNT(*) FILTER (
        WHERE departure_datetime >= CURRENT_DATE - INTERVAL '3 months'
    ) AS viajes_ultimos_3_meses,
    COUNT(*) FILTER (
        WHERE departure_datetime >= CURRENT_DATE - INTERVAL '6 months'
          AND status = 'completed'
    ) AS viajes_completados_ultimos_6_meses
FROM trips;

--Verificacion de indices extra

SELECT
    t.relname AS tabla,
    i.relname AS indice,
    pg_get_indexdef(i.oid) AS definicion
FROM pg_class t
JOIN pg_index ix ON t.oid = ix.indrelid
JOIN pg_class i ON i.oid = ix.indexrelid
JOIN pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname = 'public'
  AND t.relname IN ('drivers', 'trips', 'deliveries')
ORDER BY t.relname, i.relname;

--Creacion de indices extra

-- vencimiento licencia

CREATE INDEX idx_drivers_license_expiry
ON drivers (license_expiry);


SELECT
    indexname,
    indexdef
FROM pg_indexes
WHERE schemaname = 'public'
  AND indexname = 'idx_drivers_license_expiry';

--relación entre entregas y viajes

CREATE INDEX idx_deliveries_trip_id
ON deliveries (trip_id);

--entregas por estado y fecha

CREATE INDEX idx_deliveries_status_scheduled
ON deliveries (delivery_status, scheduled_datetime);

--viajes por conductor

CREATE INDEX idx_trips_driver_id
ON trips (driver_id);

--viajes por ruta

CREATE INDEX idx_trips_route_id
ON trips (route_id);

-- MEDICION DE RENDIMIENTO

-- Query 1

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    vehicle_type,
    COUNT(*) AS cantidad
FROM vehicles
GROUP BY vehicle_type
ORDER BY cantidad DESC;

--Query 2

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    first_name,
    last_name,
    license_number,
    license_expiry
FROM drivers
WHERE license_expiry < CURRENT_DATE + INTERVAL '30 days'
ORDER BY license_expiry;

-- Query 3

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    status,
    COUNT(*) AS total_viajes
FROM trips
GROUP BY status;

-- Query 4

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    r.destination_city,
    COUNT(DISTINCT t.trip_id) AS total_viajes,
    COUNT(d.delivery_id) AS total_entregas,
    SUM(d.package_weight_kg) AS peso_total_kg
FROM routes r
INNER JOIN trips t ON r.route_id = t.route_id
INNER JOIN deliveries d ON t.trip_id = d.trip_id
WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '60 days'
GROUP BY r.destination_city
ORDER BY total_entregas DESC;

-- Query 6

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    dr.driver_id,
    dr.first_name || ' ' || dr.last_name AS conductor,
    COUNT(DISTINCT t.trip_id) AS total_viajes,
    COUNT(d.delivery_id) AS total_entregas,
    ROUND(
        COUNT(d.delivery_id)::NUMERIC /
        NULLIF(COUNT(DISTINCT t.trip_id), 0), 2
    ) AS promedio_entregas_por_viaje,
    ROUND(COUNT(d.delivery_id)::NUMERIC / 180, 2)
        AS promedio_entregas_diarias
FROM drivers dr
INNER JOIN trips t ON dr.driver_id = t.driver_id
INNER JOIN deliveries d ON t.trip_id = d.trip_id
WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '6 months'
    AND t.status = 'completed'
GROUP BY dr.driver_id, dr.first_name, dr.last_name
HAVING COUNT(DISTINCT t.trip_id) >= 10
ORDER BY promedio_entregas_por_viaje DESC;

-- Query 8

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    TO_CHAR(d.scheduled_datetime, 'Day') AS dia_semana,
    EXTRACT(DOW FROM d.scheduled_datetime) AS num_dia,
    COUNT(*) AS total_entregas,
    COUNT(
        CASE
            WHEN d.delivered_datetime >
                 d.scheduled_datetime + INTERVAL '30 minutes'
            THEN 1
        END
    ) AS entregas_retrasadas,
    ROUND(
        100.0 * COUNT(
            CASE
                WHEN d.delivered_datetime >
                     d.scheduled_datetime + INTERVAL '30 minutes'
                THEN 1
            END
        ) / COUNT(*), 2
    ) AS porcentaje_retrasos,
    AVG(
        EXTRACT(EPOCH FROM (
            d.delivered_datetime - d.scheduled_datetime
        )) / 60
    ) AS minutos_promedio_diferencia
FROM deliveries d
WHERE d.delivery_status = 'delivered'
    AND d.scheduled_datetime >= CURRENT_DATE - INTERVAL '90 days'
GROUP BY dia_semana, num_dia
ORDER BY num_dia;

-- Query 10

EXPLAIN (ANALYZE, BUFFERS)
WITH conductor_metricas AS (
    SELECT
        d.driver_id,
        d.first_name || ' ' || d.last_name AS nombre,
        COUNT(DISTINCT t.trip_id) AS viajes,
        COUNT(DISTINCT del.delivery_id) AS entregas,
        AVG(t.fuel_consumed_liters / NULLIF(r.distance_km, 0)) * 100 AS consumo_100km,
        COUNT(
            CASE
                WHEN del.delivered_datetime <= del.scheduled_datetime
                THEN 1
            END
        )::NUMERIC /
        NULLIF(COUNT(del.delivery_id), 0) * 100 AS puntualidad_pct
    FROM drivers d
    JOIN trips t ON d.driver_id = t.driver_id
    JOIN routes r ON t.route_id = r.route_id
    LEFT JOIN deliveries del ON t.trip_id = del.trip_id
    WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '3 months'
    GROUP BY d.driver_id, d.first_name, d.last_name
    HAVING COUNT(DISTINCT t.trip_id) >= 20
)
SELECT
    nombre,
    viajes,
    entregas,
    ROUND(consumo_100km, 2) AS consumo_100km,
    ROUND(puntualidad_pct, 2) AS puntualidad_pct,
    RANK() OVER (ORDER BY puntualidad_pct DESC) AS rank_puntualidad,
    RANK() OVER (ORDER BY consumo_100km ASC) AS rank_eficiencia,
    RANK() OVER (ORDER BY entregas DESC) AS rank_productividad,
    (
        RANK() OVER (ORDER BY puntualidad_pct DESC) +
        RANK() OVER (ORDER BY consumo_100km ASC) +
        RANK() OVER (ORDER BY entregas DESC)
    ) / 3.0 AS score_promedio
FROM conductor_metricas
ORDER BY score_promedio ASC
LIMIT 20;

--Query 11

EXPLAIN (ANALYZE, BUFFERS)
WITH viajes_mensuales AS (
    SELECT
        DATE_TRUNC('month', departure_datetime) AS mes,
        COUNT(*) AS total_viajes,
        SUM(total_weight_kg) AS peso_total,
        AVG(fuel_consumed_liters) AS combustible_promedio
    FROM trips
    WHERE status = 'completed'
    GROUP BY DATE_TRUNC('month', departure_datetime)
)
SELECT
    TO_CHAR(mes, 'YYYY-MM') AS periodo,
    total_viajes,
    LAG(total_viajes, 1) OVER (ORDER BY mes) AS viajes_mes_anterior,
    LEAD(total_viajes, 1) OVER (ORDER BY mes) AS viajes_mes_siguiente,
    total_viajes - LAG(total_viajes, 1) OVER (ORDER BY mes) AS cambio_absoluto,
    ROUND(
        (total_viajes - LAG(total_viajes, 1) OVER (ORDER BY mes))::NUMERIC /
        NULLIF(LAG(total_viajes, 1) OVER (ORDER BY mes), 0) * 100, 2
    ) AS cambio_porcentual,
    ROUND(peso_total / 1000, 2) AS toneladas_transportadas,
    ROUND(combustible_promedio, 2) AS combustible_promedio_viaje,
    AVG(total_viajes) OVER (
        ORDER BY mes ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    ) AS promedio_movil_3m
FROM viajes_mensuales
ORDER BY mes DESC
LIMIT 12;

--Comprobacion de indices

SELECT
    tablename,
    indexname,
    indexdef
FROM pg_indexes
WHERE schemaname = 'public'
  AND indexname IN (
      'idx_drivers_license_expiry',
      'idx_deliveries_trip_id',
      'idx_deliveries_status_scheduled',
      'idx_trips_driver_id',
      'idx_trips_route_id'
  )
ORDER BY tablename, indexname;

--Estadisticas de uso

SELECT
    schemaname,
    relname AS tabla,
    indexrelname AS indice,
    idx_scan AS exploraciones,
    idx_tup_read AS registros_leidos,
    idx_tup_fetch AS registros_recuperados
FROM pg_stat_user_indexes
WHERE indexrelname IN (
    'idx_drivers_license_expiry',
    'idx_deliveries_trip_id',
    'idx_deliveries_status_scheduled',
    'idx_trips_driver_id',
    'idx_trips_route_id'
)
ORDER BY relname, indexrelname;