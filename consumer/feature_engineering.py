#!/usr/bin/env python3

import logging
import sys
from datetime import datetime, timedelta

import dateutil.parser
import pymongo
from pymongo.errors import ConnectionFailure, OperationFailure

# --- Configuración ---
MONGO_URI = "mongodb://localhost:27017/?replicaSet=rs0" # Se requiere Replica Set
MONGO_DB_NAME = 'truck_data_db'
SOURCE_COLLECTION = 'curated_events'  # Leer de...
DEST_COLLECTION = 'curated_features' # Escribir en...
ROLLING_WINDOW_MINUTES = 10

# --- Configuración del Logging ---
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - [FEATURES] - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)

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

def get_previous_event(db_collection, truck_id, current_timestamp_str):
    """
    Busca el evento inmediatamente anterior para el mismo camión.
    """
    try:
        # Busca el evento más reciente *anterior* al timestamp actual
        result = list(db_collection.find(
            {
                'truck_id': truck_id,
                'event_timestamp': {'$lt': current_timestamp_str}
            },
            sort=[('event_timestamp', pymongo.DESCENDING)],
            limit=1
        ))
        return result[0] if result else None
    except Exception as e:
        log.warning(f"Error buscando evento previo para {truck_id}: {e}")
        return None

def get_window_events(db_collection, truck_id, current_timestamp_obj):
    """
    Obtiene todos los eventos dentro de la ventana de tiempo (ej. 10 min)
    para el mismo camión.
    """
    try:
        start_time_obj = current_timestamp_obj - timedelta(minutes=ROLLING_WINDOW_MINUTES)
        
        results = list(db_collection.find(
            {
                'truck_id': truck_id,
                'event_timestamp': {
                    '$gte': start_time_obj.isoformat(),
                    '$lte': current_timestamp_obj.isoformat()
                }
            }
        ))
        return results
    except Exception as e:
        log.warning(f"Error buscando ventana de eventos para {truck_id}: {e}")
        return []

def print_feature_dictionary():
    """Imprime el diccionario de características en el log."""
    log.info("--- Feature Dictionary ---")
    log.info("| Feature Name                | Type    | Description                                       |")
    log.info("|-----------------------------|---------|---------------------------------------------------|")
    log.info("| time_since_last_event_sec   | Float   | Segundos transcurridos desde el evento anterior.  |")
    log.info("| speed_rolling_mean_10m      | Float   | Velocidad promedio en los últimos 10 min.         |")
    log.info("| speed_rate_of_change        | Float   | Aceleración/Desaceleración (km/h) vs evento ant.  |")
    log.info("| is_stopped_with_cargo       | Boolean | (status=='detenido' AND speed==0 AND cargo > 100) |")
    log.info("| is_engine_temp_anomaly      | Boolean | abs(engine_temp_c_z_score) > 2.5                  |")
    log.info("------------------------------")


# --- Función Principal del Pipeline ---

def main():
    log.info("Iniciando pipeline de Ingeniería de Características (Change Stream)...")
    db = connect_to_db(MONGO_URI, MONGO_DB_NAME)
    
    # Imprimir el diccionario al iniciar
    print_feature_dictionary()
    
    # Colecciones
    source_coll = db[SOURCE_COLLECTION]
    dest_coll = db[DEST_COLLECTION]
    
    pipeline = [{'$match': {'operationType': 'insert'}}]
    
    try:
        # "Escuchar" la colección de eventos curados
        with source_coll.watch(pipeline) as stream:
            log.info(f"Escuchando 'inserts' en '{SOURCE_COLLECTION}'...")
            
            for change in stream:
                doc = change['fullDocument']
                event_id = doc['_id']
                truck_id = doc['truck_id']
                
                try:
                    # Objeto datetime para cálculos
                    current_ts_obj = dateutil.parser.isoparse(doc['event_timestamp'])
                    log.info(f"[{event_id}] Procesando features para camión {truck_id}...")
                    
                    # 1. Obtener datos históricos necesarios
                    prev_event = get_previous_event(source_coll, truck_id, doc['event_timestamp'])
                    window_events = get_window_events(source_coll, truck_id, current_ts_obj)
                    
                    # --- Inicializar variables de features ---
                    feat_time_since_last_sec = None
                    feat_speed_rate_of_change = None
                    feat_speed_rolling_mean_10m = None
                    feat_is_stopped_with_cargo = False
                    feat_is_engine_temp_anomaly = False

                    # --- Cálculo de Features ---
                    
                    # Features basadas en el evento anterior
                    if prev_event:
                        # 1. time_since_last_event_sec
                        prev_ts_obj = dateutil.parser.isoparse(prev_event['event_timestamp'])
                        delta_seconds = (current_ts_obj - prev_ts_obj).total_seconds()
                        feat_time_since_last_sec = round(delta_seconds, 2)
                        
                        # 2. speed_rate_of_change
                        prev_speed = prev_event.get('speed_kmh')
                        curr_speed = doc.get('speed_kmh')
                        if prev_speed is not None and curr_speed is not None:
                            feat_speed_rate_of_change = round(curr_speed - prev_speed, 2)

                    # Features basadas en la ventana de tiempo
                    # 3. speed_rolling_mean_10m
                    speeds_in_window = [
                        e.get('speed_kmh') for e in window_events 
                        if e.get('speed_kmh') is not None
                    ]
                    if speeds_in_window:
                        mean_speed = sum(speeds_in_window) / len(speeds_in_window)
                        feat_speed_rolling_mean_10m = round(mean_speed, 2)
                        
                    # Features contextuales (basadas en el evento actual)
                    # 4. is_stopped_with_cargo
                    status = doc.get('status')
                    speed = doc.get('speed_kmh')
                    cargo = doc.get('cargo_weight_kg')
                    if (status == 'detenido' and 
                        speed == 0 and 
                        cargo is not None and cargo > 100):
                        feat_is_stopped_with_cargo = True
                        
                    # 5. is_engine_temp_anomaly
                    z_score = doc.get('engine_temp_c_z_score')
                    if z_score is not None and abs(z_score) > 2.5:
                         feat_is_engine_temp_anomaly = True
                         
                    # --- Construir el documento final de features ---
                    feature_document = {
                        '_id': event_id, # Link al evento original
                        'event_id': event_id,
                        'truck_id': truck_id,
                        'timestamp': doc['event_timestamp'],
                        'time_since_last_event_sec': feat_time_since_last_sec,
                        'speed_rolling_mean_10m': feat_speed_rolling_mean_10m,
                        'speed_rate_of_change': feat_speed_rate_of_change,
                        'is_stopped_with_cargo': feat_is_stopped_with_cargo,
                        'is_engine_temp_anomaly': feat_is_engine_temp_anomaly
                    }
                    
                    # Guardar en MongoDB
                    dest_coll.replace_one(
                        {'_id': event_id},
                        feature_document,
                        upsert=True
                    )
                    log.info(f"[{event_id}] Features guardadas en '{DEST_COLLECTION}'.")
                
                except Exception as e:
                    log.error(f"[{event_id}] Error al calcular features para {doc}: {e}")

    except OperationFailure as e:
        log.error(f"Error de operación con Change Stream: {e}")
        log.error("Asegúrese de que MongoDB esté corriendo como un Replica Set.")
    except KeyboardInterrupt:
        log.info("Proceso detenido por el usuario (KeyboardInterrupt).")
    except Exception as e:
        log.error(f"Error inesperado en el Change Stream: {e}")
    finally:
        log.info("Cerrando pipeline de features.")

if __name__ == "__main__":
    main()