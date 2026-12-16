"""
FleetLogix - Pipeline ETL Automático
Extrae de PostgreSQL, Transforma y Carga en Snowflake
Ejecución diaria automatizada
"""

import os
import time
import json
import logging
from pathlib import Path
from datetime import datetime, timedelta, date
from typing import Dict, List, Tuple

import psycopg2
import snowflake.connector
import pandas as pd
import numpy as np
import schedule
import sys

try:
    import holidays as _holidays
    CO_HOLIDAYS = _holidays.country_holidays('CO', years=range(2015, 2036))
except Exception:  # librería no instalada: pip install holidays
    CO_HOLIDAYS = None

from dotenv import load_dotenv

# ==========================================
# CONFIGURACIÓN DE VARIABLES DE ENTORNO
# ==========================================

BASE_DIR = Path(__file__).resolve().parent

# Orden: variable FLEETLOGIX_ENV_PATH -> ruta original -> Credenciales.env junto al script
ENV_PATH = Path(os.getenv(
    "FLEETLOGIX_ENV_PATH",
    r"C:\Users\duvan\OneDrive\Desktop\Pi_Ds\Cred\Credenciales.env"
))
if not ENV_PATH.exists():
    ENV_PATH = BASE_DIR / "Credenciales.env"

load_dotenv(ENV_PATH)

def obtener_variable(nombre):
    valor = os.getenv(nombre)

    if valor is None or valor.strip() == "":
        raise ValueError(
            f"No se encontró la variable {nombre} en credenciales.env"
        )

    return valor

# Configuración de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_pipeline.log'),
        logging.StreamHandler()
    ]
)

# Configuración de conexiones
POSTGRES_CONFIG = {
    'host': obtener_variable('PG_HOST'),
    'database': obtener_variable('PG_DATABASE'),
    'user': obtener_variable('PG_USER'),
    'password': obtener_variable('PG_PASSWORD'),
    'port': int(obtener_variable('PG_PORT'))
}

SNOWFLAKE_CONFIG = {
    'user': obtener_variable('SF_USER'),
    'password': obtener_variable('SF_PASSWORD'),
    'account': obtener_variable('SF_ACCOUNT'),
    'warehouse': obtener_variable('SF_WAREHOUSE'),
    'database': obtener_variable('SF_DATABASE'),
    'schema': obtener_variable('SF_SCHEMA'),
    'role': obtener_variable('SF_ROLE')
}

class FleetLogixETL:
    def __init__(self):
        self.initial_load = True
        self.lookback_days = 15
        self.pg_conn = None
        self.sf_conn = None
        self.batch_id = int(datetime.now().timestamp())
        self.metrics = {
            'records_extracted': 0,
            'records_transformed': 0,
            'records_loaded': 0,
            'errors': 0,
            'rejected_records': 0
        }
        self.rejections = {}


    def show_metrics(self):
        """Mostrar resumen de métricas del ETL"""

        print("\n" + "=" * 45)
        print("       RESUMEN DE EJECUCION ETL")
        print("=" * 45)

        print(f"Batch ID: {self.batch_id}")
        print(f"Registros extraídos: {self.metrics['records_extracted']}")
        print(f"Registros transformados: {self.metrics['records_transformed']}")
        print(f"Registros cargados: {self.metrics['records_loaded']}")
        print(f"Errores: {self.metrics['errors']}")
        print(f"Registros rechazados por calidad: {self.metrics['rejected_records']}")
        for regla, cantidad in self.rejections.items():
            print(f"   - {regla}: {cantidad}")

        print("=" * 45 + "\n")

    
    def connect_databases(self):
        """Establecer conexiones con PostgreSQL y Snowflake"""
        try:
            # PostgreSQL
            self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
            logging.info(" Conectado a PostgreSQL")
            
            # Snowflake
            self.sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
            logging.info(" Conectado a Snowflake")
            
            return True
        except Exception as e:
            logging.error(f" Error en conexión: {e}")
            return False
    
    
    
    def extract_daily_data(
        self,
        fecha_inicio=None,
        fecha_fin=None
    ) -> pd.DataFrame:
        """Extraer datos de PostgreSQL por intervalo de fechas."""

        logging.info("Iniciando extracción de datos...")

        # =====================================================
        # 1. DETERMINAR EL PERÍODO DE EXTRACCIÓN
        # =====================================================

        if fecha_inicio is not None and fecha_fin is not None:

            if fecha_inicio >= fecha_fin:
                raise ValueError(
                    "fecha_inicio debe ser anterior a fecha_fin."
                )

            date_filter = """
                AND d.delivered_datetime >= %s
                AND d.delivered_datetime < %s
            """

            date_params = (fecha_inicio, fecha_fin)

            logging.info(
                f"Extracción histórica: {fecha_inicio} hasta {fecha_fin}"
            )

        elif fecha_inicio is None and fecha_fin is None:

            date_filter = """
                AND d.delivered_datetime >= CURRENT_DATE - INTERVAL '1 day'
                AND d.delivered_datetime < CURRENT_DATE
            """

            date_params = ()

            logging.info("Extracción diaria: día anterior")

        else:
            raise ValueError(
                "Debes proporcionar fecha_inicio y fecha_fin juntas."
            )

        # =====================================================
        # 2. CONSULTA SQL
        # =====================================================

        query = f"""
            WITH deliveries_per_trip AS (
                SELECT
                    trip_id,
                    COUNT(*) AS total_deliveries_in_trip
                FROM deliveries
                WHERE delivery_status = 'delivered'
                  AND delivered_datetime IS NOT NULL
                  AND trip_id IS NOT NULL
                GROUP BY trip_id
            )

            SELECT
                -- ENTREGA
                d.delivery_id,
                d.trip_id,
                d.tracking_number,
                d.customer_name,
                d.delivery_address,
                d.package_weight_kg,
                d.scheduled_datetime,
                d.delivered_datetime,
                d.delivery_status,
                d.recipient_signature,

                -- VIAJE
                t.vehicle_id,
                t.driver_id,
                t.route_id,
                t.departure_datetime,
                t.arrival_datetime,
                t.fuel_consumed_liters,
                t.total_weight_kg,
                t.status AS trip_status,

                COALESCE(
                    dpt.total_deliveries_in_trip,
                    0
                ) AS total_deliveries_in_trip,

                -- VEHICULO
                v.license_plate,
                v.vehicle_type,
                v.capacity_kg,
                v.fuel_type,
                v.acquisition_date,
                v.status AS vehicle_status,

                -- CONDUCTOR
                dr.employee_code,
                dr.first_name,
                dr.last_name,
                dr.license_number,
                dr.license_expiry,
                dr.phone,
                dr.hire_date,
                dr.status AS driver_status,

                -- RUTA
                r.route_code,
                r.origin_city,
                r.destination_city,
                r.distance_km,
                r.estimated_duration_hours,
                r.toll_cost,

                -- MANTENIMIENTO
                m.last_maintenance_date

            FROM deliveries d

            LEFT JOIN trips t
                ON d.trip_id = t.trip_id

            LEFT JOIN deliveries_per_trip dpt
                ON d.trip_id = dpt.trip_id

            LEFT JOIN vehicles v
                ON t.vehicle_id = v.vehicle_id

            LEFT JOIN drivers dr
                ON t.driver_id = dr.driver_id

            LEFT JOIN routes r
                ON t.route_id = r.route_id

            LEFT JOIN (
                SELECT
                    vehicle_id,
                    MAX(maintenance_date) AS last_maintenance_date
                FROM maintenance
                GROUP BY vehicle_id
            ) m
                ON v.vehicle_id = m.vehicle_id

            WHERE d.delivery_status = 'delivered'
              AND d.delivered_datetime IS NOT NULL
              {date_filter}

            ORDER BY d.delivery_id;
        """

        # =====================================================
        # 3. EJECUTAR EXTRACCIÓN
        # =====================================================

        try:
            df = pd.read_sql(
                query,
                self.pg_conn,
                params=date_params
            )

            self.metrics['records_extracted'] = len(df)

            logging.info(
                f"Extraídos {len(df)} registros"
            )

            return df

        except Exception as e:
            logging.error(
                f"Error en extracción: {e}"
            )

            self.metrics['errors'] += 1
            raise


    
    

    def transform_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """Transformar datos para el modelo dimensional con control de calidad."""

        logging.info("Iniciando transformación de datos...")

        try:
            if df.empty:
                logging.warning("No hay registros para transformar")
                return pd.DataFrame()

            df = df.copy()
            total_inicial = len(df)
            self.rejections = {}

            def aplicar_regla(nombre, df_actual, mascara_valida):
                """Conserva solo las filas válidas y registra cuántas rechaza."""
                mascara_valida = mascara_valida.fillna(False).astype(bool)
                rechazadas = int((~mascara_valida).sum())
                if rechazadas:
                    self.rejections[nombre] = (
                        self.rejections.get(nombre, 0) + rechazadas
                    )
                    logging.warning(
                        f"Calidad: {rechazadas} registros rechazados "
                        f"por la regla '{nombre}'"
                    )
                return df_actual[mascara_valida].copy()

            # =====================================================
            # 1. CONVERSION DE FECHAS
            # =====================================================

            for column in [
                'scheduled_datetime', 'delivered_datetime',
                'departure_datetime', 'arrival_datetime'
            ]:
                df[column] = pd.to_datetime(df[column], errors='coerce')

            df = aplicar_regla(
                'fechas_obligatorias_nulas', df,
                df['scheduled_datetime'].notna() & df['delivered_datetime'].notna()
            )

            # =====================================================
            # 2. TIEMPOS (nunca negativos)
            # =====================================================

            # Duración real de la entrega: salida del viaje -> entrega
            df['delivery_time_minutes'] = (
                (df['delivered_datetime'] - df['departure_datetime'])
                .dt.total_seconds() / 60
            ).round(2)

            df = aplicar_regla(
                'tiempo_entrega_negativo_o_nulo', df,
                df['delivery_time_minutes'].notna()
                & (df['delivery_time_minutes'] >= 0)
            )

            # Retraso frente a lo programado (>= 0 por construcción)
            df['delay_minutes'] = (
                ((df['delivered_datetime'] - df['scheduled_datetime'])
                 .dt.total_seconds() / 60).clip(lower=0)
            ).round(2)

            df['is_on_time'] = df['delivered_datetime'] <= df['scheduled_datetime']

            # =====================================================
            # 3. VALIDACIONES DE CALIDAD
            # =====================================================

            df = aplicar_regla(
                'viaje_sin_entregas_completadas', df,
                df['total_deliveries_in_trip'].notna()
                & (df['total_deliveries_in_trip'] > 0)
            )

            df = aplicar_regla(
                'distancia_o_combustible_invalido', df,
                df['distance_km'].notna() & (df['distance_km'] > 0)
                & df['fuel_consumed_liters'].notna()
                & (df['fuel_consumed_liters'] > 0)
            )

            df = aplicar_regla(
                'peso_paquete_invalido', df,
                df['package_weight_kg'].notna()
                & (df['package_weight_kg'] > 0)
                & (df['package_weight_kg'] < 10000)
            )

            df = aplicar_regla(
                'viaje_nulo', df, df['trip_id'].notna()
            )

            if df.empty:
                logging.warning("Ningún registro superó el control de calidad")
                self.metrics['records_transformed'] = 0
                self.metrics['rejected_records'] = total_inicial
                return df

            # =====================================================
            # 4. METRICAS DEL VIAJE
            # =====================================================

            df['deliveries_in_trip'] = df['total_deliveries_in_trip']

            df['trip_duration_hours'] = (
                (df['arrival_datetime'] - df['departure_datetime'])
                .dt.total_seconds() / 3600
            ).round(2)

            df['distance_km_per_delivery'] = df['distance_km'] / df['deliveries_in_trip']
            df['fuel_per_delivery'] = df['fuel_consumed_liters'] / df['deliveries_in_trip']

            df['deliveries_per_hour'] = np.nan
            valid_duration = (
                df['trip_duration_hours'].notna()
                & (df['trip_duration_hours'] > 0)
            )
            df.loc[valid_duration, 'deliveries_per_hour'] = (
                df.loc[valid_duration, 'deliveries_in_trip']
                / df.loc[valid_duration, 'trip_duration_hours']
            )
            df['deliveries_per_hour'] = df['deliveries_per_hour'].round(2)

            df['fuel_efficiency_km_per_liter'] = (
                df['distance_km'] / df['fuel_consumed_liters']
            ).round(2)

            # =====================================================
            # 5. PARAMETROS ECONOMICOS SIMULADOS
            # =====================================================

            FUEL_COST_PER_LITER = 5000
            BASE_REVENUE_PER_DELIVERY = 20000
            REVENUE_PER_KG = 500

            df['fuel_cost_per_delivery'] = df['fuel_per_delivery'] * FUEL_COST_PER_LITER
            df['toll_cost_per_delivery'] = (
                df['toll_cost'].fillna(0) / df['deliveries_in_trip']
            )
            df['cost_per_delivery'] = (
                df['fuel_cost_per_delivery'] + df['toll_cost_per_delivery']
            ).round(2)
            df['revenue_per_delivery'] = (
                BASE_REVENUE_PER_DELIVERY + df['package_weight_kg'] * REVENUE_PER_KG
            ).round(2)
            df['economic_data_type'] = 'SIMULATED'

            # =====================================================
            # 6. REGISTRO DE PROCESAMIENTO
            # =====================================================

            df['etl_processed_at'] = pd.Timestamp.now()

            self.metrics['records_transformed'] = len(df)
            self.metrics['rejected_records'] = total_inicial - len(df)

            logging.info(
                f"Transformados {len(df)} de {total_inicial} registros "
                f"({self.metrics['rejected_records']} rechazados por calidad)"
            )
            if self.rejections:
                logging.info(f"Detalle de rechazos: {self.rejections}")

            return df

        except Exception as e:
            logging.error(f"Error en transformación: {e}")
            self.metrics['errors'] += 1
            raise


    def load_dimensions(self, df: pd.DataFrame):
        """Cargar y actualizar las seis dimensiones en Snowflake."""

        logging.info(" Iniciando carga de las seis dimensiones...")

        cursor = self.sf_conn.cursor()

        try:

            # =====================================================
            # FUNCION AUXILIAR: INSERTAR DATOS POR LOTES
            # =====================================================

            def insert_batches(sql, records, batch_size=10000):

                total = len(records)

                for i in range(0, total, batch_size):

                    batch = records[i:i + batch_size]

                    cursor.executemany(sql, batch)

                    logging.info(
                        f" Lote procesado: "
                        f"{min(i + batch_size, total)}/{total}"
                    )

            # =====================================================
            # 1. DIM_CUSTOMER
            # =====================================================

            logging.info(" Cargando DIM_CUSTOMER...")

            customer_query = """
                SELECT
                    UPPER(TRIM(customer_name)) AS customer_name_key,
                    MIN(TRIM(customer_name)) AS customer_name,
                    MIN(delivered_datetime)::DATE AS first_delivery_date,
                    COUNT(*) AS total_deliveries
                FROM deliveries
                WHERE delivery_status = 'delivered'
                AND delivered_datetime IS NOT NULL
                AND customer_name IS NOT NULL
                AND TRIM(customer_name) <> ''
                GROUP BY UPPER(TRIM(customer_name));
            """

            customers_df = pd.read_sql(
                customer_query,
                self.pg_conn
            )

            if not customers_df.empty:

                customers_df['customer_category'] = np.select(
                    [
                        customers_df['total_deliveries'] >= 20,
                        customers_df['total_deliveries'] >= 5
                    ],
                    [
                        'Frecuente',
                        'Regular'
                    ],
                    default='Ocasional'
                )

                cursor.execute("""
                    CREATE OR REPLACE TEMPORARY TABLE TMP_CUSTOMERS (
                        CUSTOMER_NAME_KEY TEXT,
                        CUSTOMER_NAME TEXT,
                        FIRST_DELIVERY_DATE DATE,
                        TOTAL_DELIVERIES NUMBER,
                        CUSTOMER_CATEGORY TEXT
                    )
                """)

                customer_records = list(
                    customers_df[
                        [
                            'customer_name_key',
                            'customer_name',
                            'first_delivery_date',
                            'total_deliveries',
                            'customer_category'
                        ]
                    ].itertuples(index=False, name=None)
                )

                insert_batches("""
                    INSERT INTO TMP_CUSTOMERS (
                        CUSTOMER_NAME_KEY,
                        CUSTOMER_NAME,
                        FIRST_DELIVERY_DATE,
                        TOTAL_DELIVERIES,
                        CUSTOMER_CATEGORY
                    )
                    VALUES (%s, %s, %s, %s, %s)
                """, customer_records)

                cursor.execute("""
                    MERGE INTO DIM_CUSTOMER target
                    USING TMP_CUSTOMERS source

                    ON UPPER(TRIM(target.CUSTOMER_NAME))
                    = source.CUSTOMER_NAME_KEY

                    WHEN MATCHED THEN UPDATE SET

                        target.FIRST_DELIVERY_DATE =
                            LEAST(
                                COALESCE(
                                    target.FIRST_DELIVERY_DATE,
                                    source.FIRST_DELIVERY_DATE
                                ),
                                source.FIRST_DELIVERY_DATE
                            ),

                        target.TOTAL_DELIVERIES =
                            source.TOTAL_DELIVERIES,

                        target.CUSTOMER_CATEGORY =
                            source.CUSTOMER_CATEGORY

                    WHEN NOT MATCHED THEN INSERT (
                        CUSTOMER_KEY,
                        CUSTOMER_ID,
                        CUSTOMER_NAME,
                        CUSTOMER_TYPE,
                        CITY,
                        FIRST_DELIVERY_DATE,
                        TOTAL_DELIVERIES,
                        CUSTOMER_CATEGORY
                    )
                    VALUES (
                        SEQ_CUSTOMER_KEY.NEXTVAL,
                        NULL,
                        source.CUSTOMER_NAME,
                        NULL,
                        NULL,
                        source.FIRST_DELIVERY_DATE,
                        source.TOTAL_DELIVERIES,
                        source.CUSTOMER_CATEGORY
                    )
                """)

                logging.info(
                    f" DIM_CUSTOMER: {len(customers_df)} clientes procesados."
                )

            # =====================================================
            # 2. DIM_DRIVER - SCD TIPO 2
            # =====================================================

            logging.info(" Cargando DIM_DRIVER...")

            
            driver_query = """
                SELECT
                    driver_id,
                    employee_code,
                    TRIM(CONCAT(first_name, ' ', last_name)) AS full_name,
                    license_number,
                    license_expiry,
                    phone,
                    hire_date,
                    status
                FROM drivers;
            """

            drivers_df = pd.read_sql(
                driver_query,
                self.pg_conn
            )

            if not drivers_df.empty:

                drivers_df['hire_date'] = pd.to_datetime(
                    drivers_df['hire_date'],
                    errors='coerce'
                )

                fecha_actual = pd.Timestamp.now().normalize()

                dias_experiencia = (
                    fecha_actual - drivers_df['hire_date']
                ).dt.days

                drivers_df['experience_months'] = (
                    dias_experiencia / 30.4375
                ).round().astype('Int64')

                drivers_df.loc[
                    drivers_df['hire_date'] > fecha_actual,
                    'experience_months'
                ] = pd.NA

                cursor.execute("""
                    CREATE OR REPLACE TEMPORARY TABLE TMP_DRIVERS (
                        DRIVER_ID NUMBER,
                        EMPLOYEE_CODE TEXT,
                        FULL_NAME TEXT,
                        LICENSE_NUMBER TEXT,
                        LICENSE_EXPIRY DATE,
                        PHONE TEXT,
                        HIRE_DATE DATE,
                        EXPERIENCE_MONTHS NUMBER,
                        STATUS TEXT
                    )
                """)

                driver_records = list(
                    drivers_df[
                        [
                            'driver_id',
                            'employee_code',
                            'full_name',
                            'license_number',
                            'license_expiry',
                            'phone',
                            'hire_date',
                            'experience_months',
                            'status'
                        ]
                    ].itertuples(index=False, name=None)
                )

                duplicados = drivers_df[
                    drivers_df.duplicated(
                        subset=['driver_id'],
                        keep=False
                    )
                ]

                if not duplicados.empty:
                    raise ValueError(
                        f"Se encontraron {len(duplicados)} registros duplicados "
                        "por driver_id en drivers_df."
                    )

                logging.info(
                    f"Validación DIM_DRIVER: {len(drivers_df)} conductores únicos."
                )

                insert_batches("""
                    INSERT INTO TMP_DRIVERS (
                        DRIVER_ID,
                        EMPLOYEE_CODE,
                        FULL_NAME,
                        LICENSE_NUMBER,
                        LICENSE_EXPIRY,
                        PHONE,
                        HIRE_DATE,
                        EXPERIENCE_MONTHS,
                        STATUS
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, driver_records)

                # Cerrar versiones anteriores cuando cambian atributos

                cursor.execute("""
                    UPDATE DIM_DRIVER target
                    SET
                        VALID_TO = DATEADD(DAY, -1, CURRENT_DATE()),
                        IS_CURRENT = FALSE
                    FROM TMP_DRIVERS source
                    WHERE target.DRIVER_ID = source.DRIVER_ID
                    AND target.IS_CURRENT = TRUE
                    AND HASH(
                        target.EMPLOYEE_CODE,
                        target.FULL_NAME,
                        target.LICENSE_NUMBER,
                        target.LICENSE_EXPIRY,
                        target.PHONE,
                        target.HIRE_DATE,
                        target.EXPERIENCE_MONTHS,
                        target.STATUS
                    ) IS DISTINCT FROM HASH(
                        source.EMPLOYEE_CODE,
                        source.FULL_NAME,
                        source.LICENSE_NUMBER,
                        source.LICENSE_EXPIRY,
                        source.PHONE,
                        source.HIRE_DATE,
                        source.EXPERIENCE_MONTHS,
                        source.STATUS
                    )
                """)

                # Insertar nuevos conductores o nuevas versiones

                cursor.execute("""
                    INSERT INTO DIM_DRIVER (
                        DRIVER_KEY,
                        DRIVER_ID,
                        EMPLOYEE_CODE,
                        FULL_NAME,
                        LICENSE_NUMBER,
                        LICENSE_EXPIRY,
                        PHONE,
                        HIRE_DATE,
                        EXPERIENCE_MONTHS,
                        STATUS,
                        PERFORMANCE_CATEGORY,
                        VALID_FROM,
                        VALID_TO,
                        IS_CURRENT
                    )
                    SELECT
                        SEQ_DRIVER_KEY.NEXTVAL,
                        source.DRIVER_ID,
                        source.EMPLOYEE_CODE,
                        source.FULL_NAME,
                        source.LICENSE_NUMBER,
                        source.LICENSE_EXPIRY,
                        source.PHONE,
                        source.HIRE_DATE,
                        source.EXPERIENCE_MONTHS,
                        source.STATUS,
                        NULL,
                        CURRENT_DATE(),
                        NULL,
                        TRUE
                    FROM TMP_DRIVERS source
                    LEFT JOIN DIM_DRIVER target
                        ON target.DRIVER_ID = source.DRIVER_ID
                        AND target.IS_CURRENT = TRUE
                    WHERE target.DRIVER_KEY IS NULL
                """)

                logging.info(
                    f"DIM_DRIVER: {len(drivers_df)} conductores procesados."
                )

            # =====================================================
            # 3. DIM_ROUTE
            # =====================================================

            logging.info(" Cargando DIM_ROUTE...")

            route_query = """
                SELECT
                    route_id,
                    route_code,
                    origin_city,
                    destination_city,
                    distance_km,
                    estimated_duration_hours,
                    toll_cost
                FROM routes;
            """

            routes_df = pd.read_sql(
                route_query,
                self.pg_conn
            )

            if not routes_df.empty:

                cursor.execute("""
                    CREATE OR REPLACE TEMPORARY TABLE TMP_ROUTES (
                        ROUTE_ID NUMBER,
                        ROUTE_CODE TEXT,
                        ORIGIN_CITY TEXT,
                        DESTINATION_CITY TEXT,
                        DISTANCE_KM NUMBER(18,2),
                        ESTIMATED_DURATION_HOURS NUMBER(18,2),
                        TOLL_COST NUMBER(18,2)
                    )
                """)

                route_records = list(
                    routes_df[
                        [
                            'route_id',
                            'route_code',
                            'origin_city',
                            'destination_city',
                            'distance_km',
                            'estimated_duration_hours',
                            'toll_cost'
                        ]
                    ].itertuples(index=False, name=None)
                )

                insert_batches("""
                    INSERT INTO TMP_ROUTES (
                        ROUTE_ID,
                        ROUTE_CODE,
                        ORIGIN_CITY,
                        DESTINATION_CITY,
                        DISTANCE_KM,
                        ESTIMATED_DURATION_HOURS,
                        TOLL_COST
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, route_records)

                cursor.execute("""
                    MERGE INTO DIM_ROUTE target

                    USING TMP_ROUTES source

                    ON target.ROUTE_ID = source.ROUTE_ID

                    WHEN MATCHED THEN UPDATE SET
                        target.ROUTE_CODE = source.ROUTE_CODE,
                        target.ORIGIN_CITY = source.ORIGIN_CITY,
                        target.DESTINATION_CITY = source.DESTINATION_CITY,
                        target.DISTANCE_KM = source.DISTANCE_KM,
                        target.ESTIMATED_DURATION_HOURS =
                            source.ESTIMATED_DURATION_HOURS,
                        target.TOLL_COST = source.TOLL_COST

                    WHEN NOT MATCHED THEN INSERT (
                        ROUTE_KEY,
                        ROUTE_ID,
                        ROUTE_CODE,
                        ORIGIN_CITY,
                        DESTINATION_CITY,
                        DISTANCE_KM,
                        ESTIMATED_DURATION_HOURS,
                        TOLL_COST,
                        DIFFICULTY_LEVEL,
                        ROUTE_TYPE
                    )
                    VALUES (
                        SEQ_ROUTE_KEY.NEXTVAL,
                        source.ROUTE_ID,
                        source.ROUTE_CODE,
                        source.ORIGIN_CITY,
                        source.DESTINATION_CITY,
                        source.DISTANCE_KM,
                        source.ESTIMATED_DURATION_HOURS,
                        source.TOLL_COST,
                        NULL,
                        NULL
                    )
                """)

                logging.info(
                    f" DIM_ROUTE: {len(routes_df)} rutas procesadas."
                )

            
            # =====================================================
            # 4. DIM_VEHICLE - SCD TIPO 2
            # =====================================================

            logging.info(" Cargando DIM_VEHICLE...")

            vehicle_query = """
                SELECT
                    v.vehicle_id,
                    v.license_plate,
                    v.vehicle_type,
                    v.capacity_kg,
                    v.fuel_type,
                    v.acquisition_date,
                    v.status,
                    m.last_maintenance_date
                FROM vehicles v

                LEFT JOIN (
                    SELECT
                        vehicle_id,
                        MAX(maintenance_date) AS last_maintenance_date
                    FROM maintenance
                    GROUP BY vehicle_id
                ) m
                    ON v.vehicle_id = m.vehicle_id;
            """

            vehicles_df = pd.read_sql(
                vehicle_query,
                self.pg_conn
            )

            if not vehicles_df.empty:

                # Calcular antigüedad del vehículo en años completos

                acquisition_dates = pd.to_datetime(
                    vehicles_df['acquisition_date'],
                    errors='coerce'
                )

                today = pd.Timestamp.now().normalize()

                vehicles_df['vehicle_age_years'] = (
                    acquisition_dates.apply(
                        lambda date: (
                            today.year - date.year
                            - (
                                (today.month, today.day)
                                < (date.month, date.day)
                            )
                        ) if pd.notna(date) else None
                    )
                )

                # Crear tabla temporal

                cursor.execute("""
                    CREATE OR REPLACE TEMPORARY TABLE TMP_VEHICLES (
                        VEHICLE_ID NUMBER,
                        LICENSE_PLATE TEXT,
                        VEHICLE_TYPE TEXT,
                        CAPACITY_KG NUMBER(18,2),
                        FUEL_TYPE TEXT,
                        ACQUISITION_DATE DATE,
                        VEHICLE_AGE_YEARS NUMBER,
                        STATUS TEXT,
                        LAST_MAINTENANCE_DATE DATE
                    )
                """)

                vehicle_records = list(
                    vehicles_df[
                        [
                            'vehicle_id',
                            'license_plate',
                            'vehicle_type',
                            'capacity_kg',
                            'fuel_type',
                            'acquisition_date',
                            'vehicle_age_years',
                            'status',
                            'last_maintenance_date'
                        ]
                    ].itertuples(index=False, name=None)
                )

                # Insertar datos en la tabla temporal

                insert_batches("""
                    INSERT INTO TMP_VEHICLES (
                        VEHICLE_ID,
                        LICENSE_PLATE,
                        VEHICLE_TYPE,
                        CAPACITY_KG,
                        FUEL_TYPE,
                        ACQUISITION_DATE,
                        VEHICLE_AGE_YEARS,
                        STATUS,
                        LAST_MAINTENANCE_DATE
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, vehicle_records)

                # Cerrar versiones anteriores cuando cambian atributos

                cursor.execute("""
                    UPDATE DIM_VEHICLE target

                    SET
                        VALID_TO = DATEADD(
                            DAY, -1, CURRENT_DATE()
                        ),
                        IS_CURRENT = FALSE

                    FROM TMP_VEHICLES source

                    WHERE target.VEHICLE_ID = source.VEHICLE_ID
                    AND target.IS_CURRENT = TRUE

                    AND HASH(
                        target.LICENSE_PLATE,
                        target.VEHICLE_TYPE,
                        target.CAPACITY_KG,
                        target.FUEL_TYPE,
                        target.ACQUISITION_DATE,
                        target.STATUS,
                        target.LAST_MAINTENANCE_DATE,
                        target.VEHICLE_AGE_YEARS
                    ) IS DISTINCT FROM HASH(
                        source.LICENSE_PLATE,
                        source.VEHICLE_TYPE,
                        source.CAPACITY_KG,
                        source.FUEL_TYPE,
                        source.ACQUISITION_DATE,
                        source.STATUS,
                        source.LAST_MAINTENANCE_DATE,
                        source.VEHICLE_AGE_YEARS
                    )
                """)

                # Insertar vehículos nuevos o nuevas versiones

                cursor.execute("""
                    INSERT INTO DIM_VEHICLE (
                        VEHICLE_KEY,
                        VEHICLE_ID,
                        LICENSE_PLATE,
                        VEHICLE_TYPE,
                        CAPACITY_KG,
                        FUEL_TYPE,
                        ACQUISITION_DATE,
                        STATUS,
                        LAST_MAINTENANCE_DATE,
                        VALID_FROM,
                        VALID_TO,
                        IS_CURRENT,
                        VEHICLE_AGE_YEARS
                    )

                    SELECT
                        SEQ_VEHICLE_KEY.NEXTVAL,
                        source.VEHICLE_ID,
                        source.LICENSE_PLATE,
                        source.VEHICLE_TYPE,
                        source.CAPACITY_KG,
                        source.FUEL_TYPE,
                        source.ACQUISITION_DATE,
                        source.STATUS,
                        source.LAST_MAINTENANCE_DATE,
                        CURRENT_DATE(),
                        NULL,
                        TRUE,
                        source.VEHICLE_AGE_YEARS

                    FROM TMP_VEHICLES source

                    LEFT JOIN DIM_VEHICLE target
                        ON target.VEHICLE_ID = source.VEHICLE_ID
                        AND target.IS_CURRENT = TRUE

                    WHERE target.VEHICLE_KEY IS NULL
                """)

                logging.info(
                    f" DIM_VEHICLE: {len(vehicles_df)} vehículos procesados."
                )


          
            # =====================================================
            # 5. DIM_DATE
            # =====================================================

            logging.info(" Cargando DIM_DATE...")

            date_query = """
                SELECT scheduled_datetime::DATE AS calendar_date
                FROM deliveries
                WHERE scheduled_datetime IS NOT NULL

                UNION

                SELECT delivered_datetime::DATE AS calendar_date
                FROM deliveries
                WHERE delivered_datetime IS NOT NULL;
            """

            dates_df = pd.read_sql(
                date_query,
                self.pg_conn
            )

            if not dates_df.empty:

                dates_df['calendar_date'] = pd.to_datetime(
                    dates_df['calendar_date']
                )

                date_records = []

                for date_value in pd.date_range(
                    dates_df['calendar_date'].min().normalize(),
                    dates_df['calendar_date'].max().normalize(),
                    freq='D'
                ):

                    date_value = pd.Timestamp(date_value)

                    date_key = int(date_value.strftime('%Y%m%d'))
                    quarter = date_value.quarter
                    is_weekend = date_value.weekday() >= 5
                    is_holiday = (
                        date_value.date() in CO_HOLIDAYS
                        if CO_HOLIDAYS is not None else None
                    )

                    date_records.append((
                        date_key,
                        date_value.date(),
                        date_value.isoweekday(),
                        date_value.strftime('%A'),
                        date_value.day,
                        date_value.day_of_year,
                        int(date_value.isocalendar().week),
                        date_value.month,
                        date_value.strftime('%B'),
                        quarter,
                        date_value.year,
                        is_weekend,
                        is_holiday,             # IS_HOLIDAY
                        not (is_weekend or bool(is_holiday)),  # IS_BUSINESS_DAY
                        date_value.month,       # FISCAL_MONTH
                        quarter                 # FISCAL_QUARTER
                    ))

                cursor.execute("""
                    CREATE OR REPLACE TEMPORARY TABLE TMP_DATES (
                        DATE_KEY NUMBER,
                        FULL_DATE DATE,
                        DAY_OF_WEEK NUMBER,
                        DAY_NAME TEXT,
                        DAY_OF_MONTH NUMBER,
                        DAY_OF_YEAR NUMBER,
                        WEEK_OF_YEAR NUMBER,
                        MONTH_NUMBER NUMBER,
                        MONTH_NAME TEXT,
                        QUARTER NUMBER,
                        YEAR NUMBER,
                        IS_WEEKEND BOOLEAN,
                        IS_HOLIDAY BOOLEAN,
                        IS_BUSINESS_DAY BOOLEAN,
                        FISCAL_MONTH NUMBER,
                        FISCAL_QUARTER NUMBER
                    )
                """)

                insert_batches("""
                    INSERT INTO TMP_DATES (
                        DATE_KEY,
                        FULL_DATE,
                        DAY_OF_WEEK,
                        DAY_NAME,
                        DAY_OF_MONTH,
                        DAY_OF_YEAR,
                        WEEK_OF_YEAR,
                        MONTH_NUMBER,
                        MONTH_NAME,
                        QUARTER,
                        YEAR,
                        IS_WEEKEND,
                        IS_HOLIDAY,
                        IS_BUSINESS_DAY,
                        FISCAL_MONTH,
                        FISCAL_QUARTER
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s
                    )
                """, date_records)

                cursor.execute("""
                    MERGE INTO DIM_DATE target

                    USING TMP_DATES source

                    ON target.DATE_KEY = source.DATE_KEY

                    WHEN MATCHED THEN UPDATE SET
                        target.IS_HOLIDAY = COALESCE(source.IS_HOLIDAY, target.IS_HOLIDAY),
                        target.IS_BUSINESS_DAY = source.IS_BUSINESS_DAY

                    WHEN NOT MATCHED THEN INSERT (
                        DATE_KEY,
                        FULL_DATE,
                        DAY_OF_WEEK,
                        DAY_NAME,
                        DAY_OF_MONTH,
                        DAY_OF_YEAR,
                        WEEK_OF_YEAR,
                        MONTH_NUMBER,
                        MONTH_NAME,
                        QUARTER,
                        YEAR,
                        IS_WEEKEND,
                        IS_HOLIDAY,
                        IS_BUSINESS_DAY,
                        FISCAL_MONTH,
                        FISCAL_QUARTER
                    )

                    VALUES (
                        source.DATE_KEY,
                        source.FULL_DATE,
                        source.DAY_OF_WEEK,
                        source.DAY_NAME,
                        source.DAY_OF_MONTH,
                        source.DAY_OF_YEAR,
                        source.WEEK_OF_YEAR,
                        source.MONTH_NUMBER,
                        source.MONTH_NAME,
                        source.QUARTER,
                        source.YEAR,
                        source.IS_WEEKEND,
                        source.IS_HOLIDAY,
                        source.IS_BUSINESS_DAY,
                        source.FISCAL_MONTH,
                        source.FISCAL_QUARTER
                    )
                """)

                logging.info(
                    f" DIM_DATE: {len(date_records)} fechas procesadas."
                )

            
            # =====================================================
            # 6. DIM_TIME
            # =====================================================

            logging.info(" Cargando DIM_TIME...")

            
            time_query = """
                SELECT scheduled_datetime::TIME(0) AS event_time
                FROM deliveries
                WHERE scheduled_datetime IS NOT NULL

                UNION

                SELECT delivered_datetime::TIME(0) AS event_time
                FROM deliveries
                WHERE delivered_datetime IS NOT NULL;
            """


            times_df = pd.read_sql(
                time_query,
                self.pg_conn
            )

            if not times_df.empty:

                times_df['event_time'] = pd.to_datetime(
                    times_df['event_time'].astype(str),
                    format='%H:%M:%S',
                    errors='coerce'
                )

                time_records = []

                # DIM_TIME completa: los 86.400 segundos del día. Antes se armaba solo con
                # las horas que aparecían en deliveries (::TIME(0) en PostgreSQL REDONDEA los
                # segundos), mientras que los hechos buscan la clave TRUNCANDO los segundos.
                for time_value in pd.date_range('2000-01-01', periods=86400, freq='s'):

                    hour = time_value.hour
                    minute = time_value.minute
                    second = time_value.second

                    time_key = (
                        hour * 10000
                        + minute * 100
                        + second
                    )

                    hour_12 = hour % 12 or 12

                    if hour < 6:
                        time_of_day = 'Madrugada'
                    elif hour < 12:
                        time_of_day = 'Mañana'
                    elif hour < 18:
                        time_of_day = 'Tarde'
                    else:
                        time_of_day = 'Noche'

                    if hour >= 22 or hour < 6:
                        shift_name = 'Noche'
                    elif hour < 14:
                        shift_name = 'Mañana'
                    else:
                        shift_name = 'Tarde'

                    is_peak_hour = (
                        7 <= hour < 9 or
                        17 <= hour < 19
                    )

                    is_business_hour = 8 <= hour < 18

                    time_records.append((
                        time_key,
                        hour,
                        hour_12,
                        minute,
                        second,
                        'AM' if hour < 12 else 'PM',
                        time_of_day,
                        shift_name,
                        is_peak_hour,
                        is_business_hour
                    ))

                # Eliminar posibles duplicados

                time_records = list(
                    dict.fromkeys(time_records)
                )

                cursor.execute("""
                    CREATE OR REPLACE TEMPORARY TABLE TMP_TIMES (
                        TIME_KEY NUMBER,
                        HOUR_24 NUMBER,
                        HOUR_12 NUMBER,
                        MINUTE NUMBER,
                        SECOND NUMBER,
                        AM_PM TEXT,
                        TIME_OF_DAY TEXT,
                        SHIFT_NAME TEXT,
                        IS_PEAK_HOUR BOOLEAN,
                        IS_BUSINESS_HOUR BOOLEAN
                    )
                """)

                insert_batches("""
                    INSERT INTO TMP_TIMES (
                        TIME_KEY,
                        HOUR_24,
                        HOUR_12,
                        MINUTE,
                        SECOND,
                        AM_PM,
                        TIME_OF_DAY,
                        SHIFT_NAME,
                        IS_PEAK_HOUR,
                        IS_BUSINESS_HOUR
                    )
                    VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s
                    )
                """, time_records)

                cursor.execute("""
                    MERGE INTO DIM_TIME target

                    USING TMP_TIMES source

                    ON target.TIME_KEY = source.TIME_KEY

                    WHEN NOT MATCHED THEN INSERT (
                        TIME_KEY,
                        HOUR_24,
                        HOUR_12,
                        MINUTE,
                        SECOND,
                        AM_PM,
                        TIME_OF_DAY,
                        SHIFT_NAME,
                        IS_PEAK_HOUR,
                        IS_BUSINESS_HOUR
                    )

                    VALUES (
                        source.TIME_KEY,
                        source.HOUR_24,
                        source.HOUR_12,
                        source.MINUTE,
                        source.SECOND,
                        source.AM_PM,
                        source.TIME_OF_DAY,
                        source.SHIFT_NAME,
                        source.IS_PEAK_HOUR,
                        source.IS_BUSINESS_HOUR
                    )
                """)

                logging.info(
                    f" DIM_TIME: {len(time_records)} horarios procesados."
                )


            # =====================================================
            # 7. CONFIRMAR TRANSACCION
            # =====================================================

            self.sf_conn.commit()

            logging.info(
                " Las seis dimensiones fueron procesadas correctamente."
            )

        except Exception as e:

            logging.error(
                f" Error cargando dimensiones: {e}"
            )

            self.sf_conn.rollback()

            self.metrics['errors'] += 1

            raise

        finally:

            cursor.close()


    
    
    def load_facts(self, df: pd.DataFrame):
        """Cargar hechos en Snowflake utilizando claves sustitutas."""

        logging.info("Iniciando carga de FACT_DELIVERIES...")

        if df.empty:
            logging.warning("No hay registros para cargar.")
            return

        cursor = self.sf_conn.cursor()

        try:

            # =====================================================
            # 1. OBTENER CLAVES DE LAS DIMENSIONES
            # =====================================================

            logging.info("Consultando claves dimensionales...")

            # Clientes: nombre normalizado como clave natural
            cursor.execute("""
                SELECT CUSTOMER_KEY, UPPER(TRIM(CUSTOMER_NAME))
                FROM DIM_CUSTOMER
            """)

            customer_map = {
                name: key
                for key, name in cursor.fetchall()
                if name is not None
            }

            
            # Conductores: obtener todas las versiones históricas SCD2
            cursor.execute("""
                SELECT DRIVER_ID, DRIVER_KEY, VALID_FROM, VALID_TO
                FROM DIM_DRIVER
            """)

            driver_versions = {}

            for driver_id, driver_key, valid_from, valid_to in cursor.fetchall():
                driver_versions.setdefault(driver_id, []).append({
                    "key": driver_key,
                    "valid_from": pd.Timestamp(valid_from).date(),
                    "valid_to": (
                        pd.Timestamp(valid_to).date()
                        if valid_to is not None else None
                    )
                })


            # Vehículos: obtener todas las versiones históricas SCD2
            cursor.execute("""
                SELECT VEHICLE_ID, VEHICLE_KEY, VALID_FROM, VALID_TO
                FROM DIM_VEHICLE
            """)

            vehicle_versions = {}

            for vehicle_id, vehicle_key, valid_from, valid_to in cursor.fetchall():
                vehicle_versions.setdefault(vehicle_id, []).append({
                    "key": vehicle_key,
                    "valid_from": pd.Timestamp(valid_from).date(),
                    "valid_to": (
                        pd.Timestamp(valid_to).date()
                        if valid_to is not None else None
                    )
                })


            # Rutas
            cursor.execute("""
                SELECT ROUTE_ID, ROUTE_KEY
                FROM DIM_ROUTE
            """)

            route_map = {
                route_id: route_key
                for route_id, route_key in cursor.fetchall()
            }

            # Fechas
            cursor.execute("""
                SELECT FULL_DATE, DATE_KEY
                FROM DIM_DATE
            """)

            date_map = {
                pd.Timestamp(full_date).date(): date_key
                for full_date, date_key in cursor.fetchall()
            }

            # Horas
            cursor.execute("""
                SELECT TIME_KEY
                FROM DIM_TIME
            """)

            time_map = {
                int(time_key): int(time_key)
                for (time_key,) in cursor.fetchall()
            }

            # =====================================================
            # 2. CONSULTAR ENTREGAS YA CARGADAS
            # =====================================================

            cursor.execute("""
                SELECT DELIVERY_ID
                FROM FACT_DELIVERIES
            """)

            existing_deliveries = {
                delivery_id
                for (delivery_id,) in cursor.fetchall()
            }

            # =====================================================
            # 3. FUNCIONES AUXILIARES
            # =====================================================

            def to_python_value(value):
                if pd.isna(value):
                    return None

                if hasattr(value, 'item'):
                    return value.item()

                return value

            def to_datetime(value):
                if pd.isna(value):
                    return None

                return pd.Timestamp(value).to_pydatetime()

            def to_signature(value):

                if pd.isna(value):
                    return None

                if isinstance(value, (bool, np.bool_)):
                    return bool(value)

                if isinstance(value, str):
                    normalized = value.strip().lower()

                    if normalized in ('true', '1', 'yes', 'si', 'sí'):
                        return True

                    if normalized in ('false', '0', 'no'):
                        return False

                    return None

                return None

            
            def find_scd2_key(versions, natural_id, delivery_date):
                if pd.isna(delivery_date) or natural_id is None:
                    return None

                fecha = pd.Timestamp(delivery_date).date()

                matching_versions = [
                    version
                    for version in versions.get(natural_id, [])
                    if version["valid_from"] <= fecha
                    and (
                        version["valid_to"] is None
                        or fecha <= version["valid_to"]
                    )
                ]

                if len(matching_versions) != 1:
                    return None

                return matching_versions[0]["key"]


            # =====================================================
            # 4. PREPARAR REGISTROS
            # =====================================================

            fact_data = []

            skipped_duplicates = 0
            unresolved_records = []

            for _, row in df.iterrows():

                delivery_id = to_python_value(row['delivery_id'])

                # Evitar duplicados
                if delivery_id in existing_deliveries:
                    skipped_duplicates += 1
                    continue

                scheduled = pd.Timestamp(
                    row['scheduled_datetime']
                )

                delivered = pd.Timestamp(
                    row['delivered_datetime']
                )

                # Claves de fecha y hora
                date_key = date_map.get(scheduled.date())

                scheduled_time_key = int(
                    scheduled.strftime('%H%M%S')
                )

                delivered_time_key = int(
                    delivered.strftime('%H%M%S')
                )

                # Claves dimensionales
                customer_name = row['customer_name']

                customer_name_normalized = (
                    str(customer_name).strip().upper()
                    if pd.notna(customer_name)
                    else None
                )

                customer_key = (
                    customer_map.get(customer_name_normalized)
                    if customer_name_normalized
                    else None
                )

                
                # Obtener las claves históricas según la fecha programada
                delivery_date = scheduled.date()

                driver_key = find_scd2_key(
                    driver_versions,
                    to_python_value(row['driver_id']),
                    delivery_date
                )

                vehicle_key = find_scd2_key(
                    vehicle_versions,
                    to_python_value(row['vehicle_id']),
                    delivery_date
                )


                route_key = route_map.get(
                    to_python_value(row['route_id'])
                )

                scheduled_time_key = time_map.get(
                    scheduled_time_key
                )

                delivered_time_key = time_map.get(
                    delivered_time_key
                )

                # Validar dimensiones obligatorias para la relación
                missing_keys = []

                if date_key is None:
                    missing_keys.append('DATE_KEY')

                if scheduled_time_key is None:
                    missing_keys.append('SCHEDULED_TIME_KEY')

                if delivered_time_key is None:
                    missing_keys.append('DELIVERED_TIME_KEY')

                if driver_key is None:
                    missing_keys.append('DRIVER_KEY')

                if vehicle_key is None:
                    missing_keys.append('VEHICLE_KEY')

                if route_key is None:
                    missing_keys.append('ROUTE_KEY')

                if missing_keys:
                    unresolved_records.append(
                        (delivery_id, missing_keys)
                    )
                    continue

                # =================================================
                # 5. CONSTRUIR REGISTRO DE HECHOS
                # =================================================

                fact_data.append((

                    delivery_id,
                    to_python_value(row['trip_id']),

                    date_key,
                    scheduled_time_key,
                    delivered_time_key,

                    vehicle_key,
                    driver_key,
                    route_key,
                    customer_key,

                    to_python_value(row['tracking_number']),
                    to_python_value(row['package_weight_kg']),

                    to_python_value(
                        row['distance_km_per_delivery']
                    ),

                    to_python_value(
                        row['fuel_per_delivery']
                    ),

                    to_python_value(
                        row['delivery_time_minutes']
                    ),

                    to_python_value(
                        row['delay_minutes']
                    ),

                    to_python_value(
                        row['deliveries_per_hour']
                    ),

                    to_python_value(
                        row['fuel_efficiency_km_per_liter']
                    ),

                    to_python_value(
                        row['cost_per_delivery']
                    ),

                    to_python_value(
                        row['revenue_per_delivery']
                    ),

                    to_python_value(row['is_on_time']),

                    None,  # IS_DAMAGED: no existe dato de origen

                    to_signature(
                        row['recipient_signature']
                    ),

                    to_python_value(row['delivery_status']),

                    self.batch_id,

                    datetime.now()

                ))

                existing_deliveries.add(delivery_id)

            
            # =====================================================
            # 6. VALIDAR RELACIONES DIMENSIONALES
            # =====================================================

            if unresolved_records:

                logging.error(
                    f"Se encontraron {len(unresolved_records)} "
                    "registros sin alguna clave dimensional."
                )

                logging.error(
                    f"Primeros registros afectados: "
                    f"{unresolved_records[:10]}"
                )

                raise ValueError(
                    "No se puede cargar FACT_DELIVERIES: "
                    "hay relaciones dimensionales sin resolver."
                )

            # =====================================================
            # 7. INSERTAR EN LOTES
            # =====================================================

            insert_query = """
                INSERT INTO FACT_DELIVERIES (
                    DELIVERY_KEY,
                    DELIVERY_ID,
                    TRIP_ID,
                    DATE_KEY,
                    SCHEDULED_TIME_KEY,
                    DELIVERED_TIME_KEY,
                    VEHICLE_KEY,
                    DRIVER_KEY,
                    ROUTE_KEY,
                    CUSTOMER_KEY,
                    TRACKING_NUMBER,
                    PACKAGE_WEIGHT_KG,
                    DISTANCE_KM,
                    FUEL_CONSUMED_LITERS,
                    DELIVERY_TIME_MINUTES,
                    DELAY_MINUTES,
                    DELIVERIES_PER_HOUR,
                    FUEL_EFFICIENCY_KM_PER_LITER,
                    COST_PER_DELIVERY,
                    REVENUE_PER_DELIVERY,
                    IS_ON_TIME,
                    IS_DAMAGED,
                    HAS_SIGNATURE,
                    DELIVERY_STATUS,
                    ETL_BATCH_ID,
                    ETL_TIMESTAMP
                )
                VALUES (
                    SEQ_DELIVERY_KEY.NEXTVAL,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s
                )
            """

            batch_size = 1000

            for i in range(0, len(fact_data), batch_size):

                batch = fact_data[i:i + batch_size]

                cursor.executemany(
                    insert_query,
                    batch
                )

            self.sf_conn.commit()

            # =====================================================
            # 8. ACTUALIZAR METRICAS
            # =====================================================

            loaded_count = len(fact_data)

            self.metrics['records_loaded'] += loaded_count

            logging.info(
                f"Registros cargados: {loaded_count}"
            )

            logging.info(
                f"Duplicados omitidos: {skipped_duplicates}"
            )

            logging.info(
                "Carga de FACT_DELIVERIES finalizada correctamente."
            )

        except Exception as e:

            logging.error(
                f"Error cargando hechos: {e}"
            )

            self.sf_conn.rollback()

            self.metrics['errors'] += 1

            raise

        finally:

            cursor.close()

            
            
    def run_etl(self):
        """Ejecutar carga histórica inicial o carga diaria incremental."""

        start_time = datetime.now()
        logging.info(f"Iniciando ETL - Batch ID: {self.batch_id}")

        try:
            # 1. Conectar bases de datos
            if not self.connect_databases():
                raise ConnectionError(
                    "No fue posible conectar con PostgreSQL y Snowflake."
                )

            # 2. Detectar si FACT_DELIVERIES ya contiene datos
            cursor_sf = self.sf_conn.cursor()
            try:
                cursor_sf.execute("SELECT COUNT(*) FROM FACT_DELIVERIES")
                total_fact = cursor_sf.fetchone()[0]
            finally:
                cursor_sf.close()

            # 3. Primera ejecución: extraer todo el histórico disponible
            if total_fact == 0:
                logging.info(
                    "Primera carga detectada: preparando extracción histórica completa."
                )

                cursor_pg = self.pg_conn.cursor()
                try:
                    cursor_pg.execute("""
                        SELECT
                            MIN(delivered_datetime)::DATE,
                            MAX(delivered_datetime)::DATE + 1
                        FROM deliveries
                        WHERE delivery_status = 'delivered'
                          AND delivered_datetime IS NOT NULL
                    """)
                    fecha_inicio, fecha_fin = cursor_pg.fetchone()
                finally:
                    cursor_pg.close()

                if fecha_inicio is None or fecha_fin is None:
                    logging.warning(
                        "PostgreSQL no contiene entregas completadas para cargar."
                    )
                    return

                df = self.extract_daily_data(
                    fecha_inicio=fecha_inicio,
                    fecha_fin=fecha_fin
                )
            else:
                logging.info(
                    "Carga histórica detectada en Snowflake: "
                    "iniciando extracción diaria incremental."
                )
                df = self.extract_daily_data()

            # 4. Validar extracción
            if df.empty:
                logging.warning("No se encontraron entregas para procesar.")
                return

            # 5. Transformar información
            df_transformed = self.transform_data(df)
            if df_transformed.empty:
                logging.warning(
                    "La transformación no produjo registros válidos."
                )
                return

            # 6. Cargar dimensiones y hechos
            self.load_dimensions(df_transformed)
            self.load_facts(df_transformed)

            # 7. Calcular totales del lote
            self._calculate_daily_totals()

            # 8. Registrar resultados
            duration = (datetime.now() - start_time).total_seconds()
            logging.info(f"ETL completado en {duration:.2f} segundos")
            logging.info(
                f"Métricas: {json.dumps(self.metrics, indent=2)}"
            )

        except Exception as e:
            logging.error(f"Error fatal en ETL: {e}")
            self.metrics['errors'] += 1
            raise

        finally:
            self.close_connections()

    def _calculate_daily_totals(self):
            """Pre-calcular totales para reportes rápidos"""

            cursor = self.sf_conn.cursor()

            try:
                # 1. Crear tabla de totales si no existe
                cursor.execute("""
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
                    )
                """)

                # 2. Insertar los totales del lote actual
                cursor.execute("""
                    INSERT INTO DAILY_ETL_TOTALS (
                        ETL_BATCH_ID,
                        TOTAL_DELIVERIES,
                        ON_TIME_DELIVERIES,
                        DELAYED_DELIVERIES,
                        TOTAL_WEIGHT_KG,
                        TOTAL_DISTANCE_KM,
                        TOTAL_FUEL_LITERS,
                        TOTAL_COST_SIMULATED,
                        TOTAL_REVENUE_SIMULATED,
                        CALCULATION_TIMESTAMP
                    )
                    SELECT
                        %s,
                        COUNT(*),
                        COUNT_IF(IS_ON_TIME = TRUE),
                        COUNT_IF(IS_ON_TIME = FALSE),
                        COALESCE(SUM(PACKAGE_WEIGHT_KG), 0),
                        COALESCE(SUM(DISTANCE_KM), 0),
                        COALESCE(SUM(FUEL_CONSUMED_LITERS), 0),
                        COALESCE(SUM(COST_PER_DELIVERY), 0),
                        COALESCE(SUM(REVENUE_PER_DELIVERY), 0),
                        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
                    FROM FACT_DELIVERIES
                    WHERE ETL_BATCH_ID = %s
                """, (self.batch_id, self.batch_id))

                self.sf_conn.commit()

                logging.info("Totales diarios calculados correctamente.")

            except Exception as e:
                logging.error(f"Error calculando totales: {e}")
                self.sf_conn.rollback()
                self.metrics['errors'] += 1
                raise

            finally:
                cursor.close()

        
    def close_connections(self):
            """Cerrar conexiones de PostgreSQL y Snowflake"""

            if self.pg_conn is not None:
                try:
                    self.pg_conn.close()
                    logging.info("Conexión PostgreSQL cerrada.")
                except Exception as e:
                    logging.error(f"Error cerrando PostgreSQL: {e}")
                finally:
                    self.pg_conn = None

            if self.sf_conn is not None:
                try:
                    self.sf_conn.close()
                    logging.info("Conexión Snowflake cerrada.")
                except Exception as e:
                    logging.error(f"Error cerrando Snowflake: {e}")
                finally:
                    self.sf_conn = None


def job():
        """Función para programar con schedule"""
        etl = FleetLogixETL()
        etl.run_etl()

def main():
        """Función principal - Automatización diaria"""
        logging.info(" Pipeline ETL FleetLogix iniciado")
        
        # Programar ejecución diaria a las 2:00 AM
        schedule.every().day.at("02:00").do(job)
        
        logging.info(" ETL programado para ejecutarse diariamente a las 2:00 AM")
        logging.info("Presiona Ctrl+C para detener")
        
        if CO_HOLIDAYS is None:
            logging.warning(
                "Librería 'holidays' no instalada: DIM_DATE.IS_HOLIDAY quedará "
                "vacío. Ejecuta: pip install holidays"
            )

        # Ejecutar una vez al inicio (carga histórica la primera vez).
        # Usa --sin-ejecucion-inicial para solo programar la corrida de las 2:00 AM.
        if "--sin-ejecucion-inicial" not in sys.argv:
            job()
        
        # Loop infinito esperando la hora programada
        while True:
            schedule.run_pending()
            time.sleep(60)  # Verificar cada minuto



# ==========================================
# PRUEBA DE CONEXIONES
# ==========================================

def probar_conexiones():

    print("Probando PostgreSQL...")

    try:
        conn_pg = psycopg2.connect(**POSTGRES_CONFIG)
        print("PostgreSQL: conexión exitosa")
        conn_pg.close()

    except Exception as e:
        print("Error PostgreSQL:", e)

    print("Probando Snowflake...")

    try:
        conn_sf = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        print("Snowflake: conexión exitosa")
        conn_sf.close()

    except Exception as e:
        print("Error Snowflake:", e)




# ==========================================
# PRUEBA CONTROLADA DE DIMENSIONES
# ==========================================

def probar_dimensiones():

    etl = FleetLogixETL()

    try:
        logging.info("Iniciando prueba de dimensiones...")

        if etl.connect_databases():

            etl.load_dimensions(pd.DataFrame())

            logging.info(
                "Carga de dimensiones finalizada correctamente."
            )
        else:
            logging.error("No se pudieron conectar las bases de datos.")

    except Exception as e:

        logging.error(
            f"Error en prueba de dimensiones: {e}"
        )

    finally:

        etl.close_connections()

# ==========================================
    # EJECUCION PRINCIPAL
    # ==========================================

def probar_extraccion_transformacion():

        etl = FleetLogixETL()

        print(
    "¿Existe close_connections?:",
    hasattr(etl, "close_connections")
    )

        try:
            logging.info(
                "Iniciando prueba de extracción y transformación..."
            )

            if not etl.connect_databases():
                raise ConnectionError(
                    "No se pudieron conectar las bases de datos."
                )

            # 1. Extracción histórica del 5 de diciembre de 2026
            df = etl.extract_daily_data(
                fecha_inicio='2026-12-05',
                fecha_fin='2026-12-06'
)
            print("\n--- AUDITORÍA DE EXTRACCIÓN ---")

            print(
                "Viajes distintos:",
                df['trip_id'].nunique()
            )

            print(
                "Entregas extraídas:",
                len(df)
            )

            print(
                "Entregas históricas por viaje:",
                df.groupby('trip_id')[
                    'total_deliveries_in_trip'
                ].first().sum()
            )

            print(
                "Combustible original:",
                df.groupby('trip_id')[
                    'fuel_consumed_liters'
                ].first().sum()
            )

            print(
                "Distancia original:",
                df.groupby('trip_id')[
                    'distance_km'
                ].first().sum()
            )

            print(
                "Combustible prorrateado:",
                df.groupby('trip_id').apply(
                    lambda x: (
                        x['fuel_consumed_liters'].iloc[0] /
                        x['total_deliveries_in_trip'].iloc[0]
                    )
                ).sum()
            )

            print("\n--- RESULTADO DE EXTRACCIÓN ---")
            print(f"Registros extraídos: {len(df)}")

            if df.empty:
                logging.warning(
                    "No hay entregas para transformar."
                )
                return

            # 2. Transformación
            df_transformed = etl.transform_data(df)


            print("\n--- DIAGNÓSTICO POR VIAJE ---")

            auditoria = (
                df.groupby('trip_id')
                .agg(
                    entregas_lote=('delivery_id', 'count'),
                    entregas_historicas=(
                        'total_deliveries_in_trip', 'first'
                    ),
                    combustible=('fuel_consumed_liters', 'first'),
                    distancia=('distance_km', 'first')
                )
                .reset_index()
            )

            auditoria['combustible_esperado'] = (
                auditoria['combustible'] /
                auditoria['entregas_historicas']
            )

            auditoria['distancia_esperada'] = (
                auditoria['distancia'] /
                auditoria['entregas_historicas']
            )

            print(
                auditoria[
                    auditoria['entregas_lote'] >
                    auditoria['entregas_historicas']
                ].to_string(index=False)
            )

            print(
                "Viajes con más entregas en el lote que históricas:",
                (
                    auditoria['entregas_lote'] >
                    auditoria['entregas_historicas']
                ).sum()
            )


            print("\n--- AUDITORÍA DE PRORRATEO ---")

            print(
                "Viajes distintos:",
                df_transformed['trip_id'].nunique()
            )

            print(
                "Entregas del lote:",
                len(df_transformed)
            )

            print(
                "Suma de entregas por viaje:",
                df_transformed.groupby('trip_id')[
                    'total_deliveries_in_trip'
                ].first().sum()
            )

            print(
                "Combustible prorrateado:",
                df_transformed['fuel_per_delivery'].sum()
            )

            print(
                "Distancia prorrateada:",
                df_transformed['distance_km_per_delivery'].sum()
            )




            print("\n--- VALIDACIÓN DE MÉTRICAS ---")

            print(
                "Tiempos de entrega negativos (debe ser 0):",
                (df_transformed['delivery_time_minutes'] < 0).sum()
            )

            print(
                "Entregas puntuales:",
                df_transformed['is_on_time'].sum()
            )

            print(
                "Entregas retrasadas:",
                (~df_transformed['is_on_time']).sum()
            )

            print(
                "Valores no finitos en deliveries_per_hour:",
                (~np.isfinite(df_transformed['deliveries_per_hour'])).sum()
            )

            print(
                "Distancia prorrateada total:",
                df_transformed['distance_km_per_delivery'].sum()
            )

            print(
                "Combustible prorrateado total:",
                df_transformed['fuel_per_delivery'].sum()
            )

            print("\n--- RESULTADO DE TRANSFORMACIÓN ---")
            print(f"Registros transformados: {len(df_transformed)}")

            if df_transformed.empty:
                logging.warning(
                    "La transformación no produjo registros."
                )
                return

            # 3. Validar columnas necesarias
            columns = [
                'delivery_id',
                'customer_name',
                'distance_km_per_delivery',
                'fuel_per_delivery',
                'delivery_time_minutes',
                'delay_minutes',
                'is_on_time',
                'cost_per_delivery',
                'revenue_per_delivery'
            ]

            missing_columns = [
                col for col in columns
                if col not in df_transformed.columns
            ]

            if missing_columns:
                raise ValueError(
                    f"Faltan columnas: {missing_columns}"
                )

            # 4. Revisar duplicados
            duplicates = df_transformed['delivery_id'].duplicated().sum()

            print(f"\nEntregas duplicadas: {duplicates}")

            # 5. Revisar valores nulos
            print("\n--- VALORES NULOS ---")

            print(
                df_transformed[columns].isnull().sum()
            )

            # 6. Mostrar muestra
            print("\n--- MUESTRA DE DATOS ---")

            print(
                df_transformed[columns]
                .head(10)
                .to_string(index=False)
            )

            # 7. Mostrar métricas
            print("\n--- MÉTRICAS DEL ETL ---")
            etl.show_metrics()

            logging.info(
                "Prueba de extracción y transformación finalizada."
            )

        except Exception as e:

            logging.error(
                f"Error en prueba: {e}"
            )

        finally:
            etl.close_connections()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logging.info("Pipeline ETL detenido manualmente por el usuario.")

    