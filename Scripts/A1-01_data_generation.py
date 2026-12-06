"""
FleetLogix - Generación de Datos Sintéticos
Genera 505000+ registros respetando relaciones y reglas de negocio
"""

import psycopg2
from psycopg2.extras import execute_batch
import pandas as pd
import numpy as np
from faker import Faker
from datetime import datetime, timedelta
import random
import logging
from tqdm import tqdm
import json

# Configuración de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('data_generation.log'),
        logging.StreamHandler()
    ]
)

# Configuración de conexión
DB_CONFIG = {
    'host': 'localhost',
    'database': 'fleetlogix_db',
    'user': 'postgres',
    'password': '19966991Mp@',  # Cambiar por tu contraseña
    'port': 5432
}

# Inicializar Faker con semilla para reproducibilidad
fake = Faker('es_CO')  # Español Colombia (por Bogotá)
Faker.seed(42)
random.seed(42)
np.random.seed(42)

class DataGenerator:
    def __init__(self, db_config):
        self.db_config = db_config
        self.connection = None
        self.cursor = None
        self.cities = ['Bogotá', 'Medellín', 'Cali', 'Barranquilla', 'Cartagena']
        
        # Contadores para logging
        self.counters = {
            'vehicles': 0,
            'drivers': 0,
            'routes': 0,
            'trips': 0,
            'deliveries': 0,
            'maintenance': 0
        }
    
    def connect(self):
        """Establecer conexión con la base de datos"""
        try:
            self.connection = psycopg2.connect(**self.db_config)
            self.cursor = self.connection.cursor()
            logging.info(" Conexión exitosa a PostgreSQL")
            return True
        except Exception as e:
            logging.error(f" Error al conectar: {e}")
            return False
    
    
    def generate_vehicles(self, count=200):
        """Generar vehículos con diferentes tipos y capacidades"""

        logging.info(f"Generando {count} vehículos...")

        vehicle_types = [
            ('Camión Grande', 5000, 'diesel', 0.3),
            ('Camión Mediano', 3000, 'diesel', 0.3),
            ('Van', 1500, 'gasolina', 0.3),
            ('Motocicleta', 50, 'gasolina', 0.1)
        ]

        # Consultar placas existentes para evitar duplicados
        self.cursor.execute("SELECT license_plate FROM vehicles")
        existing_plates = {
            row[0] for row in self.cursor.fetchall()
        }

        used_plates = set(existing_plates)
        vehicles = []

        for i in range(count):

            v_type, capacity, fuel, prob = random.choices(
                vehicle_types,
                weights=[vt[3] for vt in vehicle_types]
            )[0]

            # Generar una placa única
            while True:
                license_plate = (
                    f"{fake.random_uppercase_letter()}"
                    f"{fake.random_uppercase_letter()}"
                    f"{fake.random_uppercase_letter()}"
                    f"{random.randint(100, 999)}"
                )

                if license_plate not in used_plates:
                    used_plates.add(license_plate)
                    break

            acquisition_date = fake.date_between(
                start_date='-5y',
                end_date='-1m'
            )

            status = random.choice(
                ['active'] * 9 + ['maintenance']
            )

            vehicles.append((
                license_plate,
                v_type,
                capacity,
                fuel,
                acquisition_date,
                status
            ))

        query = """
            INSERT INTO vehicles (
                license_plate,
                vehicle_type,
                capacity_kg,
                fuel_type,
                acquisition_date,
                status
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """

        execute_batch(
            self.cursor,
            query,
            vehicles,
            page_size=100
        )

        self.connection.commit()

        self.counters['vehicles'] = count

        logging.info(f"{count} vehículos insertados")

    
    
    def generate_drivers(self, count=400):
        """Generar conductores con datos realistas"""
        logging.info(f"Generando {count} conductores...")

        drivers = []

        # Consultar licencias existentes para evitar duplicados
        self.cursor.execute(
            "SELECT license_number FROM drivers"
        )
        existing_licenses = {
            row[0] for row in self.cursor.fetchall()
        }

        used_licenses = set(existing_licenses)

        for i in range(count):
            employee_code = f"EMP{str(i+1).zfill(4)}"

            first_name = fake.first_name()
            last_name = fake.last_name()

            # Generar número de licencia único
            while True:
                license_number = str(
                    random.randint(1000000000, 9999999999)
                )

                if license_number not in used_licenses:
                    used_licenses.add(license_number)
                    break

            # Licencia vigente a la fecha de generación
            license_expiry = fake.date_between(
                start_date='today',
                end_date='+3y'
            )

            phone = f"3{random.randint(100000000, 999999999)}"

            # Fecha de contratación en los últimos cinco años
            hire_date = fake.date_between(
                start_date='-5y',
                end_date='-1w'
            )

            # 95% activos y 5% inactivos
            status = random.choice(
                ['active'] * 19 + ['inactive']
            )

            drivers.append((
                employee_code,
                first_name,
                last_name,
                license_number,
                license_expiry,
                phone,
                hire_date,
                status
            ))

        query = """
            INSERT INTO drivers (
                employee_code,
                first_name,
                last_name,
                license_number,
                license_expiry,
                phone,
                hire_date,
                status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """

        execute_batch(
            self.cursor,
            query,
            drivers,
            page_size=100
        )

        self.connection.commit()

        self.counters['drivers'] = count

        logging.info(f"{count} conductores insertados")

        
    
    def generate_routes(self, count=50):
        """Generar rutas entre las cinco ciudades principales"""
        logging.info(f"Generando {count} rutas...")

        cities = [
            'Bogotá',
            'Medellín',
            'Cali',
            'Barranquilla',
            'Cartagena'
        ]

        # Generar todas las combinaciones posibles de origen y destino
        pairs = [
            (origin, destination)
            for origin in cities
            for destination in cities
            if origin != destination
        ]

        routes = []

        for i in range(count):
            origin, destination = pairs[i % len(pairs)]

            distance = self._get_distance(origin, destination)
            duration = round(distance / random.uniform(45, 65), 2)
            toll_cost = round(distance * random.uniform(100, 250), 2)

            routes.append((
                f"R{str(i + 1).zfill(3)}",
                origin,
                destination,
                distance,
                duration,
                toll_cost
            ))

        query = """
            INSERT INTO routes (
                route_code,
                origin_city,
                destination_city,
                distance_km,
                estimated_duration_hours,
                toll_cost
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """

        execute_batch(self.cursor, query, routes, page_size=100)
        self.connection.commit()

        self.counters['routes'] = count
        logging.info(f"{count} rutas insertadas")

    def _get_distance(self, origin, destination):
        """Obtener distancia aproximada entre ciudades colombianas"""
        distances = {
            ('Bogotá', 'Medellín'): 440,
            ('Bogotá', 'Cali'): 460,
            ('Bogotá', 'Barranquilla'): 1000,
            ('Bogotá', 'Cartagena'): 1050,
            ('Medellín', 'Cali'): 420,
            ('Medellín', 'Barranquilla'): 640,
            ('Medellín', 'Cartagena'): 640,
            ('Cali', 'Barranquilla'): 1100,
            ('Cali', 'Cartagena'): 1100,
            ('Barranquilla', 'Cartagena'): 120
        }
        
        key = tuple(sorted([origin, destination]))
        return distances.get(
            (origin, destination),
            distances.get((destination, origin), 500)
        )
    
    
    def generate_trips(self, count=100000):
        """Generar viajes en dos años de operación histórica"""
        logging.info(f"Generando {count} viajes...")

        # Obtener vehículos activos con capacidad definida
        self.cursor.execute("""
            SELECT vehicle_id, capacity_kg
            FROM vehicles
            WHERE status = 'active'
            AND capacity_kg IS NOT NULL
        """)
        vehicles = self.cursor.fetchall()

        # Obtener conductores activos
        self.cursor.execute("""
            SELECT driver_id
            FROM drivers
            WHERE status = 'active'
        """)
        drivers = [d[0] for d in self.cursor.fetchall()]

        # Obtener rutas disponibles
        self.cursor.execute("""
            SELECT route_id, distance_km, estimated_duration_hours
            FROM routes
        """)
        routes = self.cursor.fetchall()

        # Verificar que existan datos para generar viajes
        if not vehicles or not drivers or not routes:
            raise ValueError(
                "No hay suficientes vehículos, conductores o rutas "
                "para generar los viajes."
            )

        # Fecha inicial: 730 días atrás
        start_date = datetime.now() - timedelta(days=730)

        trips = []
        current_date = start_date

        # Distribuir viajes a lo largo de los 730 días
        minutes_per_trip = (730 * 24 * 60) / count

        for i in tqdm(range(count), desc="Generando trips"):

            vehicle_id, capacity = random.choice(vehicles)
            capacity = float(capacity)

            driver_id = random.choice(drivers)

            route_id, distance, est_duration = random.choice(routes)
            distance = float(distance)
            est_duration = float(est_duration)

            # Horario de salida según distribución de actividad
            hour = np.random.choice(
                range(24),
                p=self._get_hourly_distribution()
            )

            departure = current_date.replace(
                hour=int(hour),
                minute=random.randint(0, 59),
                second=0,
                microsecond=0
            )

            # Duración real del viaje
            actual_duration = est_duration * random.uniform(0.8, 1.3)
            arrival = departure + timedelta(hours=actual_duration)

            # Consumo estimado de combustible
            fuel_consumed = distance * random.uniform(0.08, 0.15)

            # Peso transportado: entre 40% y 90% de capacidad
            total_weight = capacity * random.uniform(0.4, 0.9)

            # Estado del viaje
            if arrival < datetime.now():
                status = 'completed'
                arrival_datetime = arrival
            else:
                status = 'in_progress'
                arrival_datetime = None

            trips.append((
                vehicle_id,
                driver_id,
                route_id,
                departure,
                arrival_datetime,
                round(fuel_consumed, 2),
                round(total_weight, 2),
                status
            ))

            # Avanzar fecha conservando la distribución de 730 días
            current_date += timedelta(minutes=minutes_per_trip)

        # Insertar viajes en lotes de 1.000 registros
        query = """
            INSERT INTO trips (
                vehicle_id,
                driver_id,
                route_id,
                departure_datetime,
                arrival_datetime,
                fuel_consumed_liters,
                total_weight_kg,
                status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """

        batch_size = 1000

        for i in range(0, len(trips), batch_size):
            batch = trips[i:i + batch_size]

            execute_batch(
                self.cursor,
                query,
                batch,
                page_size=100
            )

            self.connection.commit()

            if (i + batch_size) % 10000 == 0:
                logging.info(
                    f"Progreso: {min(i + batch_size, count)}/{count} "
                    "viajes insertados"
                )

        self.counters['trips'] = count
        logging.info(f"{count} viajes insertados")

    
    def _get_hourly_distribution(self):
        """Distribución de probabilidad por hora del día"""
        # Más viajes en horario laboral
        probs = np.ones(24) * 0.02  # Base 2%
        probs[6:20] = 0.06  # 6am-8pm más actividad
        probs[8:12] = 0.08  # 8am-12pm pico mañana
        probs[14:18] = 0.07  # 2pm-6pm pico tarde
        return probs / probs.sum()
    
    
    def generate_deliveries(self, count=400000):
        """Generar entregas relacionadas con los viajes"""

        logging.info(f"Generando {count} entregas...")

        # Obtener viajes y ciudad de destino
        self.cursor.execute("""
            SELECT
                t.trip_id,
                t.departure_datetime,
                t.arrival_datetime,
                t.total_weight_kg,
                r.destination_city
            FROM trips t
            INNER JOIN routes r ON t.route_id = r.route_id
            ORDER BY t.trip_id
        """)

        trips_data = self.cursor.fetchall()

        if not trips_data:
            raise ValueError("No existen viajes para generar entregas.")

        deliveries = []
        delivery_counter = 0

        # Garantizar exactamente 400.000 entregas
        if len(trips_data) != 100000 or count != 400000:
            raise ValueError(
                "Se requieren exactamente 100.000 viajes "
                "y 400.000 entregas para esta distribución."
            )

        delivery_counts = (
            [2] * 10000 +
            [3] * 20000 +
            [4] * 40000 +
            [5] * 20000 +
            [6] * 10000
        )

        random.shuffle(delivery_counts)

        # Distribuir entregas entre los viajes
        for trip_index, (trip_id, departure, arrival, total_weight, city) in enumerate(
            tqdm(trips_data, desc="Generando deliveries")
        ):


            # Número de entregas por viaje (2 a 6)
            num_deliveries = delivery_counts[trip_index]

            # Distribuir el peso entre los paquetes
            weights = self._distribute_weight(
                float(total_weight),
                num_deliveries
            )

            # Tiempo estimado entre entregas
            if arrival:
                delivery_duration = (
                    arrival - departure
                ).total_seconds() / 3600

                time_per_delivery = delivery_duration / num_deliveries
            else:
                time_per_delivery = 0.5

            for i in range(num_deliveries):

                tracking_number = (
                    f"FL{datetime.now().year}"
                    f"{str(delivery_counter + 1).zfill(8)}"
                )

                customer_name = fake.name()
                delivery_address = f"{fake.street_address()}, {city}"

                package_weight = weights[i]

                # Fecha programada
                scheduled = departure + timedelta(
                    hours=time_per_delivery * (i + 0.5)
                )

                if arrival:
                    # Entregas con variación de tiempo
                    if random.random() < 0.9:
                        delivered = scheduled + timedelta(
                            minutes=random.randint(-30, 30)
                        )

                        delivered = max(departure, min(delivered, arrival))
                    else:
                        delivered = scheduled + timedelta(
                            minutes=random.randint(60, 180)
                        )

                        delivered = max(departure, min(delivered, arrival))

                    delivery_status = 'delivered'
                    signature = random.random() < 0.95

                else:
                    delivered = None
                    delivery_status = 'pending'
                    signature = False

                deliveries.append((
                    trip_id,
                    tracking_number,
                    customer_name,
                    delivery_address,
                    round(float(package_weight), 2),
                    scheduled,
                    delivered,
                    delivery_status,
                    signature
                ))

                delivery_counter += 1

        # Verificar cantidad generada
        if delivery_counter != count:
            raise ValueError(
                f"Se esperaban {count} entregas, "
                f"pero se generaron {delivery_counter}."
            )

        # Insertar registros por lotes
        query = """
            INSERT INTO deliveries (
                trip_id,
                tracking_number,
                customer_name,
                delivery_address,
                package_weight_kg,
                scheduled_datetime,
                delivered_datetime,
                delivery_status,
                recipient_signature
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """

        batch_size = 1000

        for i in range(0, len(deliveries), batch_size):
            batch = deliveries[i:i + batch_size]

            execute_batch(
                self.cursor,
                query,
                batch,
                page_size=100
            )

            self.connection.commit()

            if (i + batch_size) % 50000 == 0:
                logging.info(
                    f"Progreso: {min(i + batch_size, count)}/{count} "
                    "entregas insertadas"
                )

        self.counters['deliveries'] = delivery_counter

        logging.info(f"{delivery_counter} entregas insertadas")

    
    
    def _distribute_weight(self, total_weight, num_packages):
        """Distribuir el peso total entre los paquetes"""

        if num_packages <= 0:
            raise ValueError("El número de paquetes debe ser mayor que cero.")

        # Trabajar en gramos para conservar dos decimales
        total_grams = round(float(total_weight) * 100)

        minimum_grams = 50  # 0.50 kg por paquete

        if total_grams < num_packages * minimum_grams:
            raise ValueError(
                "El peso total no alcanza para asignar 0.50 kg "
                "a cada paquete."
            )

        # Peso mínimo garantizado por paquete
        remaining_grams = total_grams - (num_packages * minimum_grams)

        # Distribuir proporcionalmente el peso restante
        proportions = np.random.exponential(
            scale=1.0,
            size=num_packages
        )
        proportions = proportions / proportions.sum()

        exact_shares = proportions * remaining_grams
        extra_grams = np.floor(exact_shares).astype(int)

        # Repartir los gramos restantes para conservar el total exacto
        difference = remaining_grams - extra_grams.sum()

        if difference > 0:
            indexes = np.argsort(
                exact_shares - extra_grams
            )[::-1]

            extra_grams[indexes[:difference]] += 1

        weights_grams = extra_grams + minimum_grams

        return weights_grams / 100

    

    def generate_maintenance(self, count=5000):
        """Generar registros de mantenimiento de vehículos"""

        logging.info(f"Generando {count} registros de mantenimiento...")

        # Obtener estadísticas de viajes por vehículo
        self.cursor.execute("""
            SELECT
                v.vehicle_id,
                v.vehicle_type,
                COUNT(t.trip_id) AS trip_count,
                MIN(t.departure_datetime) AS first_trip,
                MAX(t.departure_datetime) AS last_trip
            FROM vehicles v
            INNER JOIN trips t ON v.vehicle_id = t.vehicle_id
            GROUP BY v.vehicle_id, v.vehicle_type
            HAVING COUNT(t.trip_id) > 0
        """)

        vehicle_stats = self.cursor.fetchall()

        if not vehicle_stats:
            raise ValueError(
                "No existen vehículos con viajes registrados "
                "para generar mantenimientos."
            )

        maintenance_types = [
            ('Cambio de aceite', 150000, 30),
            ('Revisión de frenos', 250000, 60),
            ('Cambio de llantas', 450000, 90),
            ('Mantenimiento general', 350000, 45),
            ('Revisión de motor', 500000, 60),
            ('Alineación y balanceo', 180000, 30)
        ]

        maintenance_records = []

        # Distribuir los mantenimientos entre vehículos con viajes
        for i in range(count):

            vehicle_id, vehicle_type, trip_count, first_trip, last_trip = (
                random.choice(vehicle_stats)
            )

            # Seleccionar fecha dentro del período de operación
            operation_days = max(0, (last_trip - first_trip).days)

            days_offset = random.randint(0, operation_days)

            maintenance_date = (
                first_trip + timedelta(days=days_offset)
            ).date()

            # Seleccionar tipo de mantenimiento
            maint_type, base_cost, days_next = random.choice(
                maintenance_types
            )

            cost = base_cost * random.uniform(0.8, 1.2)

            description = (
                f"{maint_type} programado para "
                f"{maintenance_date.strftime('%Y-%m-%d')}"
            )

            next_maintenance = maintenance_date + timedelta(
                days=days_next
            )

            performed_by = (
                f"{fake.first_name()} {fake.last_name()}"
            )

            maintenance_records.append((
                vehicle_id,
                maintenance_date,
                maint_type,
                description,
                round(cost, 2),
                next_maintenance,
                performed_by
            ))

        # Insertar los registros
        query = """
            INSERT INTO maintenance (
                vehicle_id,
                maintenance_date,
                maintenance_type,
                description,
                cost,
                next_maintenance_date,
                performed_by
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """

        execute_batch(
            self.cursor,
            query,
            maintenance_records,
            page_size=100
        )

        self.connection.commit()

        self.counters['maintenance'] = len(maintenance_records)

        logging.info(
            f"{len(maintenance_records)} mantenimientos insertados"
        )

    
    
    def validate_data_quality(self):
        """Validar integridad referencial y calidad de los datos"""

        logging.info("\nVALIDANDO CALIDAD DE DATOS...")

        validations = {
            "Trips sin vehículo válido": """
                SELECT COUNT(*)
                FROM trips t
                LEFT JOIN vehicles v ON t.vehicle_id = v.vehicle_id
                WHERE v.vehicle_id IS NULL
            """,

            "Trips sin conductor válido": """
                SELECT COUNT(*)
                FROM trips t
                LEFT JOIN drivers d ON t.driver_id = d.driver_id
                WHERE d.driver_id IS NULL
            """,

            "Trips sin ruta válida": """
                SELECT COUNT(*)
                FROM trips t
                LEFT JOIN routes r ON t.route_id = r.route_id
                WHERE r.route_id IS NULL
            """,

            "Deliveries sin viaje válido": """
                SELECT COUNT(*)
                FROM deliveries d
                LEFT JOIN trips t ON d.trip_id = t.trip_id
                WHERE t.trip_id IS NULL
            """,

            "Maintenance sin vehículo válido": """
                SELECT COUNT(*)
                FROM maintenance m
                LEFT JOIN vehicles v ON m.vehicle_id = v.vehicle_id
                WHERE v.vehicle_id IS NULL
            """,

            "Viajes con llegada anterior a salida": """
                SELECT COUNT(*)
                FROM trips
                WHERE arrival_datetime IS NOT NULL
                AND arrival_datetime < departure_datetime
            """,

            "Viajes con peso superior a capacidad": """
                SELECT COUNT(*)
                FROM trips t
                JOIN vehicles v ON t.vehicle_id = v.vehicle_id
                WHERE t.total_weight_kg > v.capacity_kg
            """,

            "Entregas sin número de seguimiento": """
                SELECT COUNT(*)
                FROM deliveries
                WHERE tracking_number IS NULL
                OR tracking_number = ''
            """,

            "Entregas sin peso": """
                SELECT COUNT(*)
                FROM deliveries
                WHERE package_weight_kg IS NULL
                OR package_weight_kg <= 0
            """,

            "Mantenimientos sin fecha": """
                SELECT COUNT(*)
                FROM maintenance
                WHERE maintenance_date IS NULL
            """
        }

        all_valid = True

        for description, query in validations.items():

            self.cursor.execute(query)
            invalid_records = self.cursor.fetchone()[0]

            if invalid_records > 0:
                logging.warning(
                    f"{description}: {invalid_records} registros con problemas"
                )
                all_valid = False
            else:
                logging.info(f"{description}: OK")

        # Verificar cantidades esperadas
        expected_counts = {
            'vehicles': 200,
            'drivers': 400,
            'routes': 50,
            'trips': 100000,
            'deliveries': 400000,
            'maintenance': 5000
        }

        for table, expected in expected_counts.items():

            self.cursor.execute(
                f"SELECT COUNT(*) FROM {table}"
            )

            actual = self.cursor.fetchone()[0]

            if actual != expected:
                logging.warning(
                    f"{table}: se esperaban {expected}, "
                    f"pero existen {actual} registros"
                )
                all_valid = False
            else:
                logging.info(
                    f"{table}: cantidad correcta ({actual})"
                )

        if all_valid:
            logging.info("RESULTADO: TODAS LAS VALIDACIONES FUERON EXITOSAS")
        else:
            logging.warning("RESULTADO: SE ENCONTRARON INCONSISTENCIAS")

        return all_valid

    
    
    def generate_summary_report(self):
        """Generar reporte resumen de datos generados"""

        logging.info("\nRESUMEN DE GENERACIÓN DE DATOS")
        logging.info("=" * 50)

        tables = [
            'vehicles',
            'drivers',
            'routes',
            'trips',
            'deliveries',
            'maintenance'
        ]

        total_records = 0
        table_counts = {}

        # Consultar cantidades reales en PostgreSQL
        for table in tables:

            self.cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = self.cursor.fetchone()[0]

            table_counts[table] = count
            total_records += count

            logging.info(f"{table}: {count:,} registros")

        logging.info(f"\nTOTAL: {total_records:,} registros")

        # Estadísticas de entregas por viaje
        self.cursor.execute("""
            SELECT
                AVG(delivery_count),
                MIN(delivery_count),
                MAX(delivery_count)
            FROM (
                SELECT trip_id, COUNT(*) AS delivery_count
                FROM deliveries
                GROUP BY trip_id
            ) AS delivery_stats
        """)

        avg_del, min_del, max_del = self.cursor.fetchone()

        if avg_del is not None:
            logging.info(
                f"Entregas por viaje: "
                f"Promedio={avg_del:.2f}, "
                f"Mínimo={min_del}, "
                f"Máximo={max_del}"
            )
        else:
            logging.info("No existen entregas para calcular estadísticas.")

        # Ejecutar validaciones
        validations_passed = self.validate_data_quality()

        # Construir reporte
        summary = {
            'generation_date': datetime.now().isoformat(),
            'total_records': total_records,
            'table_counts': table_counts,
            'deliveries_per_trip': {
                'average': float(avg_del) if avg_del is not None else None,
                'minimum': min_del,
                'maximum': max_del
            },
            'validations_passed': validations_passed
        }

        # Guardar reporte JSON
        with open('generation_summary.json', 'w', encoding='utf-8') as f:
            json.dump(summary, f, indent=2, ensure_ascii=False)

        logging.info("Resumen guardado en generation_summary.json")

    
    def close(self):
        """Cerrar conexión"""
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        logging.info("\n Conexión cerrada")



def main():
        """Función principal del generador de datos"""

        print("FLEETLOGIX - Generación de Datos Masivos")
        print("=" * 60)
        print("Objetivo: Generar 505.650 registros manteniendo integridad")
        print("=" * 60)

        generator = DataGenerator(DB_CONFIG)

        try:
            if not generator.connect():
                return

            # Generar tablas maestras
            generator.generate_vehicles(200)
            generator.generate_drivers(400)
            generator.generate_routes(50)

            # Generar tablas transaccionales
            generator.generate_trips(100000)
            generator.generate_deliveries(400000)
            generator.generate_maintenance(5000)

            # Generar reporte y validar información
            generator.generate_summary_report()

            logging.info("Proceso de generación finalizado.")

        except Exception as e:
            logging.error(f"Error durante la generación: {e}")

            if generator.connection:
                generator.connection.rollback()

        finally:
            generator.close()


if __name__ == "__main__":
    main()
