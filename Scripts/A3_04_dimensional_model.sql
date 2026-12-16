-- =====================================================
-- FLEETLOGIX - DATA WAREHOUSE (modelo estrella)
-- 01_fleetlogix_dw_ddl.sql  ->  ejecutar ANTES de la primera carga
-- Columnas alineadas con A3-05_etl_pipeline_corregido.py
-- =====================================================

USE ROLE ACCOUNTADMIN;

-- -----------------------------------------------------
-- 1. WAREHOUSE (se suspende y reanuda solo)
-- -----------------------------------------------------
CREATE WAREHOUSE IF NOT EXISTS FLEETLOGIX_WH
    WITH WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;

ALTER WAREHOUSE FLEETLOGIX_WH SET AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;

CREATE DATABASE IF NOT EXISTS FLEETLOGIX_DW;
USE DATABASE FLEETLOGIX_DW;
CREATE SCHEMA IF NOT EXISTS ANALYTICS;
USE SCHEMA ANALYTICS;
USE WAREHOUSE FLEETLOGIX_WH;

-- -----------------------------------------------------
-- 2. (OPCIONAL) RESET
-- Si creaste las tablas con A3-04_dimensional_model.sql, tienen columnas
-- distintas a las que inserta el ETL (month_num, shift, age_months...).
-- Si aún no has cargado hechos, descomenta este bloque y ejecútalo.
-- -----------------------------------------------------
-- DROP TABLE IF EXISTS fact_deliveries;
-- DROP TABLE IF EXISTS dim_date;
-- DROP TABLE IF EXISTS dim_time;
-- DROP TABLE IF EXISTS dim_vehicle;
-- DROP TABLE IF EXISTS dim_driver;
-- DROP TABLE IF EXISTS dim_route;
-- DROP TABLE IF EXISTS dim_customer;

-- -----------------------------------------------------
-- 3. SECUENCIAS (las usa el ETL para las llaves sustitutas)
-- -----------------------------------------------------
CREATE SEQUENCE IF NOT EXISTS SEQ_CUSTOMER_KEY START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS SEQ_DRIVER_KEY   START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS SEQ_ROUTE_KEY    START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS SEQ_VEHICLE_KEY  START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS SEQ_DELIVERY_KEY START = 1 INCREMENT = 1;

-- -----------------------------------------------------
-- 4. DIMENSIONES
-- -----------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INT PRIMARY KEY,            -- AAAAMMDD
    full_date DATE NOT NULL,
    day_of_week INT,
    day_name VARCHAR(20),
    day_of_month INT,
    day_of_year INT,
    week_of_year INT,
    month_number INT,
    month_name VARCHAR(20),
    quarter INT,
    year INT,
    is_weekend BOOLEAN,
    is_holiday BOOLEAN,                  -- festivos de Colombia
    is_business_day BOOLEAN,             -- no fin de semana y no festivo
    fiscal_month INT,
    fiscal_quarter INT
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key INT PRIMARY KEY,
    hour_24 INT,
    hour_12 INT,
    minute INT,
    second INT,
    am_pm VARCHAR(2),
    time_of_day VARCHAR(20),             -- Madrugada, Mañana, Tarde, Noche
    shift_name VARCHAR(30),              -- turnos
    is_peak_hour BOOLEAN,
    is_business_hour BOOLEAN
);

CREATE TABLE IF NOT EXISTS dim_vehicle (   -- SCD Tipo 2
    vehicle_key INT PRIMARY KEY,
    vehicle_id INT NOT NULL,
    license_plate VARCHAR(20),
    vehicle_type VARCHAR(50),
    capacity_kg DECIMAL(18,2),
    fuel_type VARCHAR(20),
    acquisition_date DATE,
    status VARCHAR(20),
    last_maintenance_date DATE,
    valid_from DATE,
    valid_to DATE,
    is_current BOOLEAN,
    vehicle_age_years INT
);

CREATE TABLE IF NOT EXISTS dim_driver (    -- SCD Tipo 2
    driver_key INT PRIMARY KEY,
    driver_id INT NOT NULL,
    employee_code VARCHAR(20),
    full_name VARCHAR(200),
    license_number VARCHAR(50),
    license_expiry DATE,
    phone VARCHAR(30),
    hire_date DATE,
    experience_months INT,
    status VARCHAR(20),
    performance_category VARCHAR(20),    -- Alto, Medio, Bajo
    valid_from DATE,
    valid_to DATE,
    is_current BOOLEAN
);

CREATE TABLE IF NOT EXISTS dim_route (
    route_key INT PRIMARY KEY,
    route_id INT NOT NULL,
    route_code VARCHAR(20),
    origin_city VARCHAR(100),
    destination_city VARCHAR(100),
    distance_km DECIMAL(18,2),
    estimated_duration_hours DECIMAL(18,2),
    toll_cost DECIMAL(18,2),
    difficulty_level VARCHAR(20),
    route_type VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key INT PRIMARY KEY,
    customer_id INT,
    customer_name VARCHAR(200),
    customer_type VARCHAR(50),
    city VARCHAR(100),
    first_delivery_date DATE,
    total_deliveries INT,
    customer_category VARCHAR(20)
);

-- -----------------------------------------------------
-- 5. TABLA DE HECHOS (1 fila = 1 entrega completada)
-- Nota: en Snowflake las FK son informativas; el ETL valida la integridad.
-- -----------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_deliveries (
    delivery_key INT PRIMARY KEY,
    delivery_id INT NOT NULL,
    trip_id INT NOT NULL,
    date_key INT REFERENCES dim_date(date_key),
    scheduled_time_key INT REFERENCES dim_time(time_key),
    delivered_time_key INT REFERENCES dim_time(time_key),
    vehicle_key INT REFERENCES dim_vehicle(vehicle_key),
    driver_key INT REFERENCES dim_driver(driver_key),
    route_key INT REFERENCES dim_route(route_key),
    customer_key INT REFERENCES dim_customer(customer_key),
    tracking_number VARCHAR(50),

    -- Métricas
    package_weight_kg DECIMAL(18,2),
    distance_km DECIMAL(18,4),
    fuel_consumed_liters DECIMAL(18,4),
    delivery_time_minutes DECIMAL(10,2),
    delay_minutes DECIMAL(10,2),
    deliveries_per_hour DECIMAL(10,2),
    fuel_efficiency_km_per_liter DECIMAL(10,2),
    cost_per_delivery DECIMAL(18,2),
    revenue_per_delivery DECIMAL(18,2),

    -- Indicadores
    is_on_time BOOLEAN,
    is_damaged BOOLEAN,                  -- sin dato de origen (NULL)
    has_signature BOOLEAN,
    delivery_status VARCHAR(20),

    -- Auditoría
    etl_batch_id NUMBER(38,0),
    etl_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Totales precalculados por lote (también los crea el ETL si no existen)
CREATE TABLE IF NOT EXISTS DAILY_ETL_TOTALS (
    ETL_BATCH_ID NUMBER NOT NULL,
    TOTAL_DELIVERIES NUMBER,
    ON_TIME_DELIVERIES NUMBER,
    DELAYED_DELIVERIES NUMBER,
    TOTAL_WEIGHT_KG FLOAT,
    TOTAL_DISTANCE_KM FLOAT,
    TOTAL_FUEL_LITERS FLOAT,
    TOTAL_COST_SIMULATED FLOAT,
    TOTAL_REVENUE_SIMULATED FLOAT,
    CALCULATION_TIMESTAMP TIMESTAMP_NTZ
);

-- -----------------------------------------------------
-- 6. SEGURIDAD: ROLES, MAPEO DE VENTAS Y VISTAS SEGURAS
-- -----------------------------------------------------
CREATE ROLE IF NOT EXISTS SALES_ANALYST;
CREATE ROLE IF NOT EXISTS OPERATIONS_ANALYST;

-- Qué clientes ve cada usuario de ventas
CREATE TABLE IF NOT EXISTS sales_customer_map (
    sales_user VARCHAR(100),
    customer_key INT
);

-- Ventas: solo los clientes asignados al usuario que consulta
CREATE OR REPLACE SECURE VIEW v_sales_deliveries AS
SELECT
    d.full_date,
    c.customer_name,
    c.customer_type,
    c.customer_category,
    f.package_weight_kg,
    f.delivery_status,
    f.is_on_time,
    f.revenue_per_delivery
FROM fact_deliveries f
JOIN dim_date d     ON f.date_key = d.date_key
JOIN dim_customer c ON f.customer_key = c.customer_key
WHERE c.customer_key IN (
    SELECT m.customer_key
    FROM sales_customer_map m
    WHERE UPPER(m.sales_user) = UPPER(CURRENT_USER())
);

-- Operaciones: ve todo
CREATE OR REPLACE SECURE VIEW v_operations_deliveries AS
SELECT
    d.full_date,
    d.is_business_day,
    t.hour_24 AS hora_programada,
    t.shift_name AS turno,
    v.license_plate,
    dr.full_name AS conductor,
    r.route_code,
    r.origin_city,
    r.destination_city,
    c.customer_name,
    f.delivery_time_minutes,
    f.delay_minutes,
    f.is_on_time,
    f.distance_km,
    f.fuel_consumed_liters,
    f.deliveries_per_hour,
    f.fuel_efficiency_km_per_liter,
    f.cost_per_delivery,
    f.revenue_per_delivery
FROM fact_deliveries f
JOIN dim_date d     ON f.date_key = d.date_key
JOIN dim_time t     ON f.scheduled_time_key = t.time_key
JOIN dim_vehicle v  ON f.vehicle_key = v.vehicle_key
JOIN dim_driver dr  ON f.driver_key = dr.driver_key
JOIN dim_route r    ON f.route_key = r.route_key
JOIN dim_customer c ON f.customer_key = c.customer_key;

-- Permisos (sin USAGE en warehouse/base/esquema los roles no pueden consultar)
GRANT USAGE ON WAREHOUSE FLEETLOGIX_WH TO ROLE SALES_ANALYST;
GRANT USAGE ON WAREHOUSE FLEETLOGIX_WH TO ROLE OPERATIONS_ANALYST;
GRANT USAGE ON DATABASE FLEETLOGIX_DW TO ROLE SALES_ANALYST;
GRANT USAGE ON DATABASE FLEETLOGIX_DW TO ROLE OPERATIONS_ANALYST;
GRANT USAGE ON SCHEMA FLEETLOGIX_DW.ANALYTICS TO ROLE SALES_ANALYST;
GRANT USAGE ON SCHEMA FLEETLOGIX_DW.ANALYTICS TO ROLE OPERATIONS_ANALYST;
GRANT SELECT ON VIEW v_sales_deliveries TO ROLE SALES_ANALYST;
GRANT SELECT ON VIEW v_operations_deliveries TO ROLE OPERATIONS_ANALYST;

-- Para probar los roles con tu propio usuario
SET mi_usuario = CURRENT_USER();
GRANT ROLE SALES_ANALYST TO USER IDENTIFIER($mi_usuario);
GRANT ROLE OPERATIONS_ANALYST TO USER IDENTIFIER($mi_usuario);

-- -----------------------------------------------------
-- 7. BLOQUE EDICIÓN ENTERPRISE (déjalo al final)
-- Si tu trial es Standard, estas sentencias fallan: en ese caso el
-- Time Travel máximo es 1 día y no hay multi-cluster.
-- -----------------------------------------------------

-- Crecimiento automático: hasta 3 clústeres según la demanda
ALTER WAREHOUSE FLEETLOGIX_WH SET
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 3
    SCALING_POLICY = 'STANDARD';

-- "Máquina del tiempo": 30 días
ALTER TABLE fact_deliveries SET DATA_RETENTION_TIME_IN_DAYS = 15;
ALTER TABLE dim_date        SET DATA_RETENTION_TIME_IN_DAYS = 15;
ALTER TABLE dim_time        SET DATA_RETENTION_TIME_IN_DAYS = 15;
ALTER TABLE dim_vehicle     SET DATA_RETENTION_TIME_IN_DAYS = 15;
ALTER TABLE dim_driver      SET DATA_RETENTION_TIME_IN_DAYS = 15;
ALTER TABLE dim_route       SET DATA_RETENTION_TIME_IN_DAYS = 15;
ALTER TABLE dim_customer    SET DATA_RETENTION_TIME_IN_DAYS = 15;
