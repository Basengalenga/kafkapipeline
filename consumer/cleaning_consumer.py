#!/usr/bin/env python3

import json
import logging
import re
from collections import defaultdict
from datetime import datetime

import pymongo
from dateutil import parser
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from pymongo.errors import ConnectionFailure

# --- Configuración ---
KAFKA_BROKER = 'localhost:9092'
TOPICS = ['truck_gps', 'truck_sensors', 'truck_status']
GROUP_ID = 'truck-cleaning-service'

MONGO_URI = "mongodb://localhost:27017/?replicaSet=rs0"
MONGO_DB = 'truck_data_db'

# --- Configuración del Logging ---
# Configura un logger detallado
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - [CLEANER] - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)

# --- Constantes de Limpieza ---
# Rangos válidos para validación
VALID_RANGES = {
    'latitude': (-90.0, 90.0),
    'longitude': (-180.0, 180.0),
    'speed_kmh': (0, 200),
    'engine_temp_c': (0, 130), # Temp. normal es 85-105, pero permitimos rango más amplio
    'oil_pressure_psi': (0, 150),
    'fuel_level_percent': (0, 100),
    'cargo_weight_kg': (0, 50000) # Límite de peso
}

# Normalización de categorías (ejemplo para 'status')
STATUS_MAP = {
    'en_ruta': 'en_ruta',
    'enruta': 'en_ruta',
    'en_mantenimiento': 'mantenimiento',
    'detenido': 'detenido',
    'cargando': 'cargando',
    'descargando': 'descargando'
    # Las mayúsculas y espacios se manejan con normalize_string
}

# --- Funciones de Conexión ---

def connect_kafka_consumer(broker, topics, group_id):
    """Intenta conectarse a Kafka como consumidor."""
    try:
        consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=[broker],
            auto_offset_reset='earliest', # Empezar desde el principio
            group_id=group_id,
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )
        log.info(f"Conectado a Kafka en {broker}, suscrito a {topics}")
        return consumer
    except NoBrokersAvailable:
        log.error(f"No se pudo conectar a Kafka en {broker}. Abortando.")
        exit(1)
    except Exception as e:
        log.error(f"Error inesperado al conectar con Kafka: {e}")
        exit(1)

def connect_mongo_client(uri, db_name):
    """Intenta conectarse a MongoDB."""
    try:
        client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=5000)
        client.server_info() # Forzar conexión para probar
        db = client[db_name]
        log.info(f"Conectado a MongoDB en {uri}, usando base de datos '{db_name}'")
        
        # Los índices ya se crean mediante el script 'init-mongo.js' 
        # al levantar el contenedor de Docker.
        # No es necesario (y causa conflictos) crearlos aquí.
        
        return db
    except ConnectionFailure:
        log.error(f"No se pudo conectar a MongoDB en {uri}. Abortando.")
        exit(1)
    except Exception as e:
        log.error(f"Error inesperado al conectar con MongoDB: {e}")
        exit(1)

# --- Funciones Auxiliares de Limpieza ---

def parse_dirty_timestamp(ts, record_id):
    """
    Intenta parsear un timestamp en cualquier formato y lo estandariza a ISO 8601.
    """
    if ts is None:
        log.warning(f"[{record_id}] Timestamp faltante (None).")
        return None
    
    try:
        # Si es un número (Unix timestamp)
        if isinstance(ts, (int, float)):
            dt = datetime.fromtimestamp(ts)
            log.info(f"[{record_id}] Timestamp Unix '{ts}' normalizado.")
            return dt.isoformat()
        
        # Si es un string (ISO, 'dd/mm/YYYY', 'mm-dd-YYYY', etc.)
        if isinstance(ts, str):
            if ts.lower() in ["no disponible", ""]:
                log.warning(f"[{record_id}] Timestamp no disponible ('{ts}').")
                return None
            
            # dateutil.parser es muy flexible
            dt = parser.parse(ts)
            log.info(f"[{record_id}] Timestamp string '{ts}' normalizado.")
            return dt.isoformat()
            
    except (parser.ParserError, ValueError, TypeError, OverflowError) as e:
        log.error(f"[{record_id}] Imposible parsear timestamp '{ts}'. Error: {e}")
        return None
    
    return None

def clean_numeric(value, record_id, field_name, num_type=float, valid_range=None):
    """
    Limpia y valida un valor numérico.
    Convierte strings, maneja 'None', y valida rangos.
    """
    if value is None:
        log.warning(f"[{record_id}] Campo numérico '{field_name}' está faltante (None).")
        return None
    
    # Si es un string, intenta extraer el número
    if isinstance(value, str):
        log.info(f"[{record_id}] Campo '{field_name}' es string ('{value}'). Intentando convertir.")
        
        # Intenta manejar textos como "veinte" (limitado)
        if value.lower() == 'veinte':
            value = 20
        elif value.lower() == 'ochenta':
            value = 80
        
        # Extrae el primer número que encuentre (ej. "85 C" -> "85")
        match = re.search(r'[-+]?\d*\.\d+|\d+', str(value))
        if match:
            value = match.group(0)
        else:
            log.warning(f"[{record_id}] String '{value}' no contiene número para '{field_name}'.")
            return None

    # Enforzar el tipo
    try:
        numeric_value = num_type(value)
    except (ValueError, TypeError):
        log.error(f"[{record_id}] Imposible convertir '{value}' a {num_type} para '{field_name}'.")
        return None
        
    # Validar rango
    if valid_range:
        min_val, max_val = valid_range
        if not (min_val <= numeric_value <= max_val):
            log.error(f"[{record_id}] Valor '{numeric_value}' fuera de rango {valid_range} para '{field_name}'. Descartando valor.")
            return None
            
    return numeric_value

def normalize_string(value, record_id, field_name, mapping=None):
    """
    Normaliza un campo de string: quita espacios, minúsculas y aplica un mapeo.
    """
    if value is None:
        log.warning(f"[{record_id}] Campo string '{field_name}' está faltante (None).")
        return None
        
    # Asegura que sea string, quita espacios y convierte a minúsculas
    try:
        normalized = str(value).strip().lower()
    except Exception:
        normalized = "" # Fallback para tipos extraños
        
    if not normalized:
        log.warning(f"[{record_id}] Campo '{field_name}' está vacío o es inválido.")
        return None
        
    # Aplica mapeo si existe
    if mapping:
        mapped_value = mapping.get(normalized, 'desconocido')
        if mapped_value == 'desconocido':
             log.warning(f"[{record_id}] Valor '{normalized}' no mapeado para '{field_name}'.")
        return mapped_value
    
    return normalized

def is_duplicate(event_id, db_collection, record_id):
    """Verifica si un event_id ya existe en la base de datos."""
    if event_id is None:
        log.warning(f"[{record_id}] event_id es None, no se puede verificar duplicado.")
        return True # Tratar como duplicado (inválido) si no tiene ID
        
    try:
        # find_one es más rápido que count_documents si solo queremos saber si existe
        if db_collection.find_one({"event_id": event_id}, {"_id": 1}):
            log.warning(f"[{record_id}] event_id '{event_id}' duplicado. Descartando.")
            return True
    except Exception as e:
        log.error(f"[{record_id}] Error al verificar duplicado para '{event_id}': {e}")
        return True # Mejor ser cauto y descartar si hay error de DB
        
    return False

# --- Funciones de Procesamiento por Tópico ---

def process_gps_message(msg, db, stats):
    """Limpia y almacena un mensaje del tópico 'truck_gps'."""
    record_id = f"gps_{msg.offset}"
    data = msg.value
    log.debug(f"[{record_id}] Procesando mensaje GPS: {data}")
    
    cleaned_doc = {
        'truck_id': normalize_string(data.get('truck_id'), record_id, 'truck_id'),
        'timestamp': parse_dirty_timestamp(data.get('timestamp'), record_id),
        'latitude': clean_numeric(data.get('latitude'), record_id, 'latitude', valid_range=VALID_RANGES['latitude']),
        'longitude': clean_numeric(data.get('longitude'), record_id, 'longitude', valid_range=VALID_RANGES['longitude']),
        'speed_kmh': clean_numeric(data.get('speed_kmh'), record_id, 'speed_kmh', num_type=int, valid_range=VALID_RANGES['speed_kmh']),
        '_raw_message_offset': msg.offset
    }
    
    # Lógica de Imputación/Descarte:
    # Para GPS, necesitamos ID, timestamp y coordenadas para que sea útil.
    if not all([cleaned_doc['truck_id'], cleaned_doc['timestamp'], cleaned_doc['latitude'], cleaned_doc['longitude']]):
        log.error(f"[{record_id}] Mensaje GPS inválido (faltan campos clave). Descartando.")
        db.gps_invalid.insert_one(data)
        stats['gps_dropped'] += 1
    else:
        # Imputar velocidad si falta
        if cleaned_doc['speed_kmh'] is None:
            log.warning(f"[{record_id}] Imputando 'speed_kmh' a 0 (cero).")
            cleaned_doc['speed_kmh'] = 0
            stats['imputed_fields'] += 1
            
        db.gps_clean.insert_one(cleaned_doc)
        stats['gps_cleaned'] += 1

def process_sensors_message(msg, db, stats):
    """Limpia y almacena un mensaje del tópico 'truck_sensors'."""
    record_id = f"sensors_{msg.offset}"
    data = msg.value
    log.debug(f"[{record_id}] Procesando mensaje de Sensores: {data}")

    cleaned_doc = {
        'truck_id': normalize_string(data.get('truck_id'), record_id, 'truck_id'),
        'timestamp': parse_dirty_timestamp(data.get('event_time'), record_id), # Ojo: nombre de campo distinto
        'engine_temp_c': clean_numeric(data.get('engine_temp_c'), record_id, 'engine_temp_c', valid_range=VALID_RANGES['engine_temp_c']),
        'oil_pressure_psi': clean_numeric(data.get('oil_pressure_psi'), record_id, 'oil_pressure_psi', valid_range=VALID_RANGES['oil_pressure_psi']),
        'fuel_level_percent': clean_numeric(data.get('fuel_level_percent'), record_id, 'fuel_level_percent', valid_range=VALID_RANGES['fuel_level_percent']),
        '_raw_message_offset': msg.offset
    }

    # Lógica de Imputación/Descarte:
    # Necesitamos ID y timestamp.
    if not all([cleaned_doc['truck_id'], cleaned_doc['timestamp']]):
        log.error(f"[{record_id}] Mensaje de Sensores inválido (faltan ID o timestamp). Descartando.")
        db.sensors_invalid.insert_one(data)
        stats['sensors_dropped'] += 1
    else:
        # Si todos los sensores fallan, es inútil
        if all(v is None for v in [cleaned_doc['engine_temp_c'], cleaned_doc['oil_pressure_psi'], cleaned_doc['fuel_level_percent']]):
             log.error(f"[{record_id}] Mensaje de Sensores no contiene datos válidos. Descartando.")
             db.sensors_invalid.insert_one(data)
             stats['sensors_dropped'] += 1
        else:
             db.sensors_clean.insert_one(cleaned_doc)
             stats['sensors_cleaned'] += 1

def process_status_message(msg, db, stats):
    """Limpia y almacena un mensaje del tópico 'truck_status'."""
    record_id = f"status_{msg.offset}"
    data = msg.value
    log.debug(f"[{record_id}] Procesando mensaje de Status: {data}")
    
    event_id = normalize_string(data.get('event_id'), record_id, 'event_id')
    
    # 1. Remover duplicados (¡La regla más importante aquí!)
    if is_duplicate(event_id, db.status_clean, record_id):
        stats['status_duplicates'] += 1
        return # No procesar más

    cleaned_doc = {
        'event_id': event_id,
        'truck_id': normalize_string(data.get('truck_id'), record_id, 'truck_id'),
        'driver_id': normalize_string(data.get('driver_id'), record_id, 'driver_id'),
        'timestamp': parse_dirty_timestamp(data.get('timestamp'), record_id),
        'status': normalize_string(data.get('status'), record_id, 'status', mapping=STATUS_MAP),
        '_raw_message_offset': msg.offset
    }

    # 2. Normalización de Unidades (Cargo)
    raw_weight = data.get('cargo_weight')
    raw_unit = data.get('cargo_unit')
    unit = normalize_string(raw_unit, record_id, 'cargo_unit')
    
    weight = clean_numeric(raw_weight, record_id, 'cargo_weight', valid_range=VALID_RANGES['cargo_weight_kg'])
    
    final_weight_kg = None
    if weight is not None:
        if unit in ['kg', 'kilogramos']:
            final_weight_kg = weight
        elif unit in ['lbs', 'libras']:
            final_weight_kg = round(weight * 0.453592, 2)
            log.info(f"[{record_id}] Convertido peso de {weight} {unit} a {final_weight_kg} kg.")
            stats['conversions'] += 1
        else:
            log.warning(f"[{record_id}] Peso {weight} tiene unidad desconocida '{unit}'. Descartando peso.")
    
    cleaned_doc['cargo_weight_kg'] = final_weight_kg

    # 3. Lógica de Imputación/Descarte:
    if not all([cleaned_doc['event_id'], cleaned_doc['truck_id'], cleaned_doc['timestamp']]):
        log.error(f"[{record_id}] Mensaje de Status inválido (faltan campos clave). Descartando.")
        db.status_invalid.insert_one(data)
        stats['status_dropped'] += 1
    else:
        # Imputar driver_id si falta
        if cleaned_doc['driver_id'] is None:
            log.warning(f"[{record_id}] Imputando 'driver_id' a 'desconocido'.")
            cleaned_doc['driver_id'] = 'desconocido'
            stats['imputed_fields'] += 1
        
        db.status_clean.insert_one(cleaned_doc)
        stats['status_cleaned'] += 1


# --- Función Principal ---

def main():
    log.info("Iniciando pipeline de limpieza de datos...")
    
    consumer = connect_kafka_consumer(KAFKA_BROKER, TOPICS, GROUP_ID)
    db = connect_mongo_client(MONGO_URI, MONGO_DB)
    
    # Estadísticas de la sesión
    stats = defaultdict(int)
    log_interval = 50 # Loguear estadísticas cada 50 mensajes
    
    try:
        for message in consumer:
            stats['total_processed'] += 1
            
            try:
                # Rutear mensaje al procesador correcto
                if message.topic == 'truck_gps':
                    process_gps_message(message, db, stats)
                elif message.topic == 'truck_sensors':
                    process_sensors_message(message, db, stats)
                elif message.topic == 'truck_status':
                    process_status_message(message, db, stats)
                
            except Exception as e:
                log.critical(f"Error fatal procesando mensaje offset {message.offset} en tópico {message.topic}: {e}")
                log.critical(f"Mensaje problemático: {message.value}")
                stats['errors'] += 1

            # Loguear estadísticas periódicamente
            if stats['total_processed'] % log_interval == 0:
                log.info("--- Resumen de Estadísticas ---")
                log.info(f"Total procesados: {stats['total_processed']}")
                log.info(f"Limpios (GPS/Sensor/Status): {stats['gps_cleaned']} / {stats['sensors_cleaned']} / {stats['status_cleaned']}")
                log.info(f"Descartados (GPS/Sensor/Status): {stats['gps_dropped']} / {stats['sensors_dropped']} / {stats['status_dropped']}")
                log.info(f"Duplicados (Status): {stats['status_duplicates']}")
                log.info(f"Campos Imputados: {stats['imputed_fields']}")
                log.info(f"Conversiones (ej. lbs->kg): {stats['conversions']}")
                log.info(f"Errores de procesamiento: {stats['errors']}")
                log.info("-------------------------------")

    except KeyboardInterrupt:
        log.info("Proceso detenido por el usuario (KeyboardInterrupt).")
    except Exception as e:
        log.error(f"Error en el bucle principal del consumidor: {e}")
    finally:
        log.info("Cerrando conexiones...")
        consumer.close()
        db.client.close()
        log.info("Pipeline detenido.")

if __name__ == "__main__":
    main()