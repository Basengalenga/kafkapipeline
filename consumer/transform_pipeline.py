#!/usr/bin/env python3

import logging
import math
import sys
from datetime import datetime

import pymongo
from pymongo.errors import ConnectionFailure, OperationFailure

# --- Configuración ---
MONGO_URI = "mongodb://localhost:27017/?replicaSet=rs0" # IMPORTANTE: Se requiere un Replica Set
MONGO_DB_NAME = 'truck_data_db'
SOURCE_COLLECTION = 'status_clean'  # La colección que "dispara" la transformación
GPS_COLLECTION = 'gps_clean'
SENSORS_COLLECTION = 'sensors_clean'
DEST_COLLECTION = 'curated_events' # El destino final

# --- Configuración del Logging ---
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - [TRANSFORM] - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)

# --- Datos de Referencia (Baselines) ---
# En un sistema real, esto vendría de otra base de datos o servicio.
# Son necesarios para calcular z_score y value_delta.
REFERENCE_DATA = {
    'engine_temp_c': {
        'baseline': 90.0,
        'mean': 95.0,
        'std_dev': 5.0
    },
    'oil_pressure_psi': {
        'baseline': 50.0,
        'mean': 55.0,
        'std_dev': 8.0
    },
    'speed_kmh': {
        'baseline': 0.0, # Línea base es estar detenido
        'mean': 70.0,  # Media en ruta
        'std_dev': 25.0
    }
}

# --- Funciones Auxiliares ---

def connect_to_db(uri, db_name):
    """Conecta a MongoDB y retorna el objeto de la base de datos."""
    try:
        client = pymongo.MongoClient(uri)
        client.admin.command('ismaster') # Forzar conexión y verificar estado
        db = client[db_name]
        log.info(f"Conectado a MongoDB en {uri}, usando DB '{db_name}'")
        
        # El índice ya fue creado por el script 'init-mongo.js'
        # db[DEST_COLLECTION].create_index([("truck_id", 1), ("event_timestamp", -1)])
        
        return db
    except ConnectionFailure as e:
        log.error(f"Error: No se pudo conectar a MongoDB en {uri}.")
        log.error("¡ASEGÚRESE DE QUE MONGODB ESTÉ CORRIENDO COMO UN REPLICA SET!")
        log.error(f"Detalle: {e}")
        sys.exit(1)

def find_nearest_event(db_collection, truck_id, target_timestamp_str):
    """
    Encuentra el evento más reciente (as-of join) para un camión
    en o antes de un timestamp específico.
    """
    try:
        # Busca el documento más reciente con timestamp <= al del evento de status
        document = db_collection.find_one(
            {
                'truck_id': truck_id,
                'timestamp': {'$lte': target_timestamp_str}
            },
            sort=[('timestamp', pymongo.DESCENDING)]
        )
        return document
    except Exception as e:
        log.error(f"Error buscando evento cercano para {truck_id} en {db_collection.name}: {e}")
        return None

def calculate_features(value, sensor_name):
    """
    Calcula value_delta, z_score y is_outlier para un valor dado.
    """
    features = {
        'delta': None,
        'z_score': None,
        'is_outlier': False
    }
    
    if value is None:
        return features

    ref = REFERENCE_DATA.get(sensor_name)
    if not ref:
        return features # No hay datos de referencia para este sensor

    # 1. value_delta
    features['delta'] = round(value - ref['baseline'], 2)
    
    # 2. z_score
    std_dev = ref['std_dev']
    if std_dev > 0:
        z_score = (value - ref['mean']) / std_dev
        features['z_score'] = round(z_score, 4)
        
        # 3. is_outlier (un umbral común es 3)
        if abs(z_score) > 3.0:
            features['is_outlier'] = True
    else:
        features['z_score'] = 0.0 # No hay desviación si std_dev es 0
        
    return features

# --- Función Principal del Pipeline ---

def main():
    log.info("Iniciando pipeline de transformación (Change Stream)...")
    db = connect_to_db(MONGO_URI, MONGO_DB_NAME)
    
    # Colecciones
    status_coll = db[SOURCE_COLLECTION]
    gps_coll = db[GPS_COLLECTION]
    sensors_coll = db[SENSORS_COLLECTION]
    curated_coll = db[DEST_COLLECTION]
    
    # Pipeline para el Change Stream: solo nos importan las inserciones
    pipeline = [{'$match': {'operationType': 'insert'}}]
    
    try:
        # Inicia el "watch" sobre la colección de status limpia
        with status_coll.watch(pipeline) as stream:
            log.info(f"Escuchando cambios (inserts) en '{SOURCE_COLLECTION}'...")
            for change in stream:
                # 1. Obtener el documento que disparó el evento
                status_doc = change['fullDocument']
                event_id = status_doc['event_id']
                truck_id = status_doc['truck_id']
                timestamp = status_doc['timestamp']
                
                log.info(f"Evento detectado: {event_id} para camión {truck_id}")

                # 2. Crear el documento curado base
                curated_event = {
                    '_id': event_id, # Usar el event_id como _id para idempotencia
                    'truck_id': truck_id,
                    'event_timestamp': timestamp,
                    'driver_id': status_doc.get('driver_id'),
                    'status': status_doc.get('status'),
                    'cargo_weight_kg': status_doc.get('cargo_weight_kg'),
                    'source_event_id': event_id
                }

                # 3. Unir (Join) con GPS
                gps_doc = find_nearest_event(gps_coll, truck_id, timestamp)
                if gps_doc:
                    curated_event['latitude'] = gps_doc.get('latitude')
                    curated_event['longitude'] = gps_doc.get('longitude')
                    curated_event['gps_timestamp'] = gps_doc.get('timestamp')
                    
                    # Calcular features para velocidad
                    speed = gps_doc.get('speed_kmh')
                    curated_event['speed_kmh'] = speed
                    features = calculate_features(speed, 'speed_kmh')
                    curated_event['speed_kmh_delta'] = features['delta']
                    curated_event['speed_kmh_z_score'] = features['z_score']
                    curated_event['speed_kmh_is_outlier'] = features['is_outlier']
                else:
                    log.warning(f"[{event_id}] No se encontró data de GPS para {truck_id} @ {timestamp}")

                # 4. Unir (Join) con Sensores
                sensors_doc = find_nearest_event(sensors_coll, truck_id, timestamp)
                if sensors_doc:
                    curated_event['sensors_timestamp'] = sensors_doc.get('timestamp')
                    
                    # Lista de sensores a procesar
                    sensor_fields = ['engine_temp_c', 'oil_pressure_psi', 'fuel_level_percent']
                    
                    for field in sensor_fields:
                        value = sensors_doc.get(field)
                        curated_event[field] = value
                        
                        # Calcular features (solo para los que tenemos referencia)
                        if field in REFERENCE_DATA:
                            features = calculate_features(value, field)
                            curated_event[f'{field}_delta'] = features['delta']
                            curated_event[f'{field}_z_score'] = features['z_score']
                            curated_event[f'{field}_is_outlier'] = features['is_outlier']
                else:
                    log.warning(f"[{event_id}] No se encontró data de Sensores para {truck_id} @ {timestamp}")
                
                # 5. Persistir el resultado
                try:
                    # Usamos replace_one con upsert=True para idempotencia
                    # Si el script se reinicia y procesa el mismo evento, solo lo sobrescribirá.
                    curated_coll.replace_one(
                        {'_id': curated_event['_id']}, 
                        curated_event, 
                        upsert=True
                    )
                    log.info(f"[{event_id}] Documento curado guardado en '{DEST_COLLECTION}'.")
                
                except Exception as e:
                    log.error(f"[{event_id}] Error al guardar documento curado: {e}")

    except OperationFailure as e:
        log.error(f"Error de operación con Change Stream: {e}")
        log.error("Asegúrese de que MongoDB esté corriendo como un Replica Set.")
    except KeyboardInterrupt:
        log.info("Proceso detenido por el usuario (KeyboardInterrupt).")
    except Exception as e:
        log.error(f"Error inesperado en el Change Stream: {e}")
    finally:
        log.info("Cerrando pipeline de transformación.")

if __name__ == "__main__":
    main()