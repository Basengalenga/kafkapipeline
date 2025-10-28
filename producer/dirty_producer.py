#!/usr/bin/env python3
"""
# ========================================================================================
# 🚀 KAFKA PRODUCER - GENERADOR DE DATOS MULTI-STREAM PARA ETL
# ========================================================================================
# 
# PROPÓSITO EDUCATIVO:
# Este producer simula tres flujos de datos realistas que encontrarán en el mundo real:
# 1. 🏙️  Smart City Sensors: Datos ambientales de ciudades inteligentes
# 2. 🛒 E-commerce Events: Interacciones de usuarios en plataformas de venta
# 3. 📱 Mobile App Analytics: Métricas de rendimiento y uso de aplicaciones móviles
#
# CONCEPTOS CLAVE DE KAFKA QUE APRENDERÁN:
# - Producer: Aplicación que ENVÍA datos a Kafka
# - Topics: Categorías donde se organizan los mensajes
# - Partitions: División de topics para paralelismo
# - Serialization: Conversión de objetos Python a bytes para transmisión
# - Batching: Agrupación de mensajes para eficiencia
# - Acknowledgments: Confirmaciones de entrega
#
# CONCEPTOS DE ETL QUE APRENDERÁN:
# - Streaming vs Batch: Procesamiento en tiempo real vs por lotes
# - Data Generation: Simulación de fuentes de datos realistas
# - Schema Design: Estructura consistente de mensajes
# - Rate Control: Control de volumen de datos
#
# PATRONES DE DISEÑO:
# - Strategy Pattern: Diferentes generadores de datos
# - Factory Pattern: Creación de producers configurables
# - Observer Pattern: Callbacks para eventos de entrega
# - Command Pattern: Configuración por argumentos
#
# Author: Data Science Lab
# Course: Trends in Data Science - ETL with Kafka
# Level: Intermediate
# ========================================================================================
"""
#!/usr/bin/env python3

import time
import json
import random
import logging
from datetime import datetime, timedelta
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# --- Configuración ---
KAFKA_BROKER = 'localhost:9092'
TOPIC_GPS = 'truck_gps'
TOPIC_SENSORS = 'truck_sensors'
TOPIC_STATUS = 'truck_status'
TOPICS = [TOPIC_GPS, TOPIC_SENSORS, TOPIC_STATUS]

# Frecuencia de envío (en segundos)
MIN_SLEEP = 2
MAX_SLEEP = 5

# --- Configuración del Logging ---
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - [PRODUCER] - %(levelname)s - %(message)s')

# --- Datos Sintéticos de Base ---
TRUCK_IDS = ['T-1001', 'T-1002', 'T-1003', 'T-1004', 'T-1005', 't-1001', ' T-1002 ']
DRIVER_IDS = ['D-001', 'D-002', 'D-003', 'D-004', 'D-005', None, 'd-001']
STATUSES = ['en_ruta', 'descargando', 'cargando', 'EN_MANTENIMIENTO', ' detenido ', 'EN_RUTA']
UNITS = ['kg', 'KG', 'Libras', 'lbs', 'kilogramos']

# Para simular IDs duplicados
recent_event_ids = [f"evt_{random.randint(10000, 20000)}" for _ in range(10)]

# --- Funciones para "Ensuciar" los Datos ---

def get_dirty_timestamp():
    """Genera timestamps en formatos inconsistentes."""
    now = datetime.now()
    format_choice = random.choice(['iso', 'unix', 'custom_dmy', 'custom_mdy', 'null', 'string_error'])
    
    if format_choice == 'iso':
        return now.isoformat()  # Formato bueno: '2025-10-27T08:30:00.123456'
    elif format_choice == 'unix':
        return int(now.timestamp())  # Formato bueno: 1761598200
    elif format_choice == 'custom_dmy':
        return now.strftime('%d/%m/%Y %H:%M:%S')  # Formato mixto: '27/10/2025 08:30:00'
    elif format_choice == 'custom_mdy':
        return now.strftime('%m-%d-%Y %I:%M %p')  # Formato mixto: '10-27-2025 08:30 AM'
    elif format_choice == 'null':
        return None  # Dato faltante
    elif format_choice == 'string_error':
        return "No disponible" # String en lugar de timestamp

def get_dirty_numeric(base_value, corruption_chance=0.25):
    """
    Corrompe un valor numérico, convirtiéndolo en string, 
    agregando unidades o dejándolo nulo.
    """
    if random.random() < corruption_chance:
        choice = random.choice(['string_num', 'string_text', 'string_unit', 'null'])
        if choice == 'string_num':
            return str(base_value)  # Tipo corrupto: "85" en lugar de 85
        if choice == 'string_text':
            return "veinte" if base_value == 20 else "ochenta" # Tipo corrupto
        if choice == 'string_unit':
            return f"{base_value} C"  # Tipo corrupto con unidad
        if choice == 'null':
            return None  # Dato faltante
    
    return base_value # Dato limpio

def get_event_id(duplicate_chance=0.2):
    """
    Genera un event_id, con probabilidad de duplicar uno reciente.
    """
    global recent_event_ids
    if random.random() < duplicate_chance and recent_event_ids:
        # ¡Duplicado!
        logging.warning("Generando un event_id duplicado intencionalmente.")
        return random.choice(recent_event_ids)
    else:
        # Genera uno nuevo
        new_id = f"evt_{random.randint(20001, 99999)}"
        recent_event_ids.pop(0) # Administra el tamaño de la lista
        recent_event_ids.append(new_id)
        return new_id

# --- Generadores de Mensajes por Tópico ---

def create_gps_message(truck_id):
    """Genera un mensaje para el tópico de GPS."""
    data = {
        'truck_id': truck_id,
        'timestamp': get_dirty_timestamp(),
        'latitude': round(random.uniform(19.0, 21.0), 6), # Coordenadas (Mérida)
        'longitude': round(random.uniform(-89.7, -89.5), 6),
        'speed_kmh': get_dirty_numeric(random.randint(0, 120), 0.1)
    }
    
    # Simula campos faltantes (Missing fields)
    if random.random() < 0.1:
        data.pop('latitude', None) # Elimina la latitud
        logging.debug(f"Generando 'latitude' faltante para {truck_id}")

    return data

def create_sensor_message(truck_id):
    """Genera un mensaje para el tópico de sensores."""
    data = {
        'truck_id': truck_id,
        'event_time': get_dirty_timestamp(),
        'engine_temp_c': get_dirty_numeric(random.uniform(85.0, 105.0)),
        'oil_pressure_psi': get_dirty_numeric(random.randint(40, 60)),
        'fuel_level_percent': random.uniform(5.0, 99.0)
    }
    
    # Simula un campo nulo (Null field)
    if random.random() < 0.15:
        data['fuel_level_percent'] = None
        logging.debug(f"Generando 'fuel_level_percent' nulo para {truck_id}")

    return data

def create_status_message(truck_id, event_id):
    """Genera un mensaje para el tópico de estado."""
    data = {
        'event_id': event_id,
        'truck_id': truck_id,
        'driver_id': random.choice(DRIVER_IDS), # Incluye nulos y minúsculas
        'timestamp': get_dirty_timestamp(),
        'status': random.choice(STATUSES), # Capitalización inconsistente
        'cargo_weight': get_dirty_numeric(random.randint(5000, 20000)),
        'cargo_unit': random.choice(UNITS) # Unidades inconsistentes
    }
    
    # Simula campo faltante (Missing field)
    if random.random() < 0.1:
        data.pop('cargo_weight', None)
        data.pop('cargo_unit', None) # Quita ambos si quita el peso
        logging.debug(f"Generando 'cargo_weight' faltante para {truck_id}")

    return data

# --- Función Principal del Productor ---

def main():
    logging.info("Iniciando productor de datos sucios...")
    
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            # Configuración para reintentos en caso de que el broker no esté listo
            retries=5,
            retry_backoff_ms=2000
        )
        logging.info(f"Conectado a Kafka en {KAFKA_BROKER}")
        
    except NoBrokersAvailable:
        logging.error(f"No se pudo conectar a Kafka en {KAFKA_BROKER}. ¿Está el broker corriendo?")
        return
    except Exception as e:
        logging.error(f"Error inesperado al conectar con Kafka: {e}")
        return

    record_counter = 0
    try:
        while True:
            record_counter += 1
            
            # Elige un camión. Incluye capitalización inconsistente y espacios.
            truck_id = random.choice(TRUCK_IDS) 
            
            # Genera un ID de evento, potencialmente duplicado
            event_id = get_event_id()

            # Genera los mensajes sucios
            msg_gps = create_gps_message(truck_id)
            msg_sensors = create_sensor_message(truck_id)
            msg_status = create_status_message(truck_id, event_id)
            
            # Envía los mensajes a sus respectivos tópicos
            producer.send(TOPIC_GPS, value=msg_gps, key=truck_id.strip().upper().encode('utf-8'))
            producer.send(TOPIC_SENSORS, value=msg_sensors, key=truck_id.strip().upper().encode('utf-8'))
            producer.send(TOPIC_STATUS, value=msg_status, key=truck_id.strip().upper().encode('utf-8'))
            
            # Log de actividad
            if record_counter % 20 == 0: # Loguea cada 20 sets de mensajes
                logging.info(f"Enviados {record_counter} sets de mensajes.")
                logging.debug(f"  [GPS]     {msg_gps}")
                logging.debug(f"  [SENSORS] {msg_sensors}")
                logging.debug(f"  [STATUS]  {msg_status}")

            # Espera unos segundos antes de la próxima iteración
            sleep_duration = random.uniform(MIN_SLEEP, MAX_SLEEP)
            time.sleep(sleep_duration)

    except KeyboardInterrupt:
        logging.info("Proceso detenido por el usuario (KeyboardInterrupt).")
    except Exception as e:
        logging.error(f"Ocurrió un error en el bucle principal: {e}")
    finally:
        logging.info("Cerrando productor de Kafka...")
        producer.flush() # Asegura que se envíen todos los mensajes pendientes
        producer.close()
        logging.info("Productor cerrado.")

if __name__ == "__main__":
    main()