#!/usr/bin/env python3

import sys
import logging
import pandas as pd
import pymongo
import matplotlib.pyplot as plt
import seaborn as sns
from pymongo.errors import ConnectionFailure

# --- Configuración ---
MONGO_URI = "mongodb://localhost:27017/?replicaSet=rs0"# No necesita Replica Set para lecturas
MONGO_DB_NAME = 'truck_data_db'

# --- Configuración del Logging y Gráficos ---
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - [EDA] - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)
sns.set_theme(style="whitegrid", palette="pastel")

# --- Funciones ---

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

def load_data(db):
    """Carga todas las colecciones relevantes en DataFrames de Pandas."""
    log.info("Cargando datos desde MongoDB a Pandas...")
    try:
        data = {
            # "Después" (Datos limpios)
            "gps_clean": pd.DataFrame(list(db.gps_clean.find())),
            "sensors_clean": pd.DataFrame(list(db.sensors_clean.find())),
            "status_clean": pd.DataFrame(list(db.status_clean.find())),
            
            # "Antes" (Datos sucios que fueron descartados)
            "gps_invalid": pd.DataFrame(list(db.gps_invalid.find())),
            "sensors_invalid": pd.DataFrame(list(db.sensors_invalid.find())),
            "status_invalid": pd.DataFrame(list(db.status_invalid.find())),
            
# --- ESTE ES EL CÓDIGO CORREGIDO ---
            # "Enriquecidos" (Para time-series)
            "features": pd.DataFrame(list(db.curated_features.find())),
        }
        
        # Cargar y renombrar 'curated' por separado para arreglar el join
        df_curated_raw = pd.DataFrame(list(db.curated_events.find()))
        if not df_curated_raw.empty and '_id' in df_curated_raw.columns:
            log.info("Renombrando columna '_id' a 'event_id' en el DataFrame 'curated'...")
            df_curated_raw = df_curated_raw.rename(columns={'_id': 'event_id'})
        
        data["curated"] = df_curated_raw
        
        log.info("Carga de datos completada.")
        for name, df in data.items():
            if df.empty:
                log.warning(f"  -> DataFrame '{name}' está vacío. (¿Los otros scripts están corriendo?)")
            else:
                log.info(f"  -> DataFrame '{name}' cargado con {len(df)} filas.")
        
        return data
    except Exception as e:
        log.error(f"Error fatal al cargar datos desde MongoDB: {e}")
        return None

def analyze_record_counts(data):
    """Imprime una tabla de resumen de registros limpios vs. descartados."""
    log.info("Generando resumen de conteo de registros...")
    
    counts = {}
    for topic in ['gps', 'sensors', 'status']:
        clean_count = len(data[f'{topic}_clean'])
        invalid_count = len(data[f'{topic}_invalid'])
        total = clean_count + invalid_count
        percent_dropped = (invalid_count / total * 100) if total > 0 else 0
        counts[topic] = (total, clean_count, invalid_count, percent_dropped)
    
    print("\n" + "="*60)
    print("--- Resumen de Registros (Limpiados vs. Descartados) ---")
    print(f"| {'Tópico':<15} | {'Total Procesados':<16} | {'Limpiados':<10} | {'Descartados':<12} |")
    print(f"|{'-'*16}|{'-'*18}|{'-'*12}|{'-'*14}|")
    
    for topic, (total, clean, invalid, percent) in counts.items():
        print(f"| truck_{topic:<10} | {total:<16} | {clean:<10} | {invalid:<12} | {percent:3.1f}%")
    print("="*60 + "\n")

def analyze_missing_data(df_invalid, df_clean, topic_name):
    """Compara los datos faltantes en los DFs sucios (invalid) vs limpios (clean)."""
    log.info(f"Analizando datos faltantes para el tópico '{topic_name}'...")
    
    # 1. "Antes" (Datos sucios/inválidos)
    if not df_invalid.empty:
        missing_before = df_invalid.isnull().sum()
        percent_before = (missing_before / len(df_invalid)) * 100
        df_missing_before = pd.DataFrame({
            'faltantes_invalid': missing_before, 
            '%_faltante_invalid': percent_before
        })
        print(f"\n--- Datos Faltantes en '{topic_name}_invalid' (N={len(df_invalid)}) ---")
        print(df_missing_before[df_missing_before['faltantes_invalid'] > 0].sort_values(by='faltantes_invalid', ascending=False))
    else:
        print(f"\nNo hay datos en '{topic_name}_invalid' para analizar.")

    # 2. "Después" (Datos limpios)
    # Nota: El 'driver_id' puede aparecer aquí si fue imputado, 
    # y 'cargo_weight_kg' si el original no era convertible.
    if not df_clean.empty:
        missing_after = df_clean.isnull().sum()
        percent_after = (missing_after / len(df_clean)) * 100
        df_missing_after = pd.DataFrame({
            'faltantes_clean': missing_after, 
            '%_faltante_clean': percent_after
        })
        print(f"\n--- Datos Faltantes en '{topic_name}_clean' (N={len(df_clean)}) ---")
        print(df_missing_after[df_missing_after['faltantes_clean'] > 0].sort_values(by='faltantes_clean', ascending=False))
    else:
        print(f"\nNo hay datos en '{topic_name}_clean' para analizar.")
    print("\n" + "="*60 + "\n")

def plot_distributions(df_invalid, df_clean):
    """
    Crea un boxplot y un histograma comparando la distribución
    de 'cargo_weight' (sucio) vs 'cargo_weight_kg' (limpio).
    """
    log.info("Generando gráficos de distribución para 'cargo_weight'...")
    
    # 1. Preparar datos "sucios"
    # pd.to_numeric con errors='coerce' simula la limpieza: 
    # convierte strings como "veinte" a NaN
    if not df_invalid.empty:
        dirty_weights = pd.to_numeric(df_invalid['cargo_weight'], errors='coerce')
        dirty_weights = dirty_weights.dropna() # Quitar los NaNs (que eran strings inválidos)
    else:
        dirty_weights = pd.Series(dtype='float64')

    # 2. Preparar datos "limpios"
    if not df_clean.empty:
        # Esta columna ya está limpia (numérica y en kg)
        clean_weights = df_clean['cargo_weight_kg'].dropna()
    else:
        clean_weights = pd.Series(dtype='float64')

    # 3. Crear DataFrames para Seaborn
    df_dirty = pd.DataFrame({'weight': dirty_weights, 'source': 'dirty (descartados)'})
    df_clean_plot = pd.DataFrame({'weight': clean_weights, 'source': 'clean (limpiados)'})
    df_combined = pd.concat([df_dirty, df_clean_plot])
    
    if df_combined.empty:
        log.warning("No hay datos de peso (limpios o sucios) para graficar.")
        return

    # 4. Graficar
    fig, axes = plt.subplots(1, 2, figsize=(16, 7))
    fig.suptitle('Comparación de Distribución: Peso de Carga (Antes vs. Después de Limpieza)', fontsize=16)
    
    # Boxplot
    sns.boxplot(ax=axes[0], x='source', y='weight', data=df_combined)
    axes[0].set_title('Boxplot de Peso (kg, aprox.)')
    axes[0].set_ylabel('Peso')
    axes[0].set_xlabel('Fuente de Datos')
    
    # Histograma (KDE)
    sns.histplot(ax=axes[1], data=df_combined, x='weight', hue='source', kde=True, element="step", common_norm=False)
    axes[1].set_title('Histograma de Peso')
    axes[1].set_xlabel('Peso (kg, aprox.)')
    axes[1].set_ylabel('Frecuencia')
    
    plt.tight_layout(rect=[0, 0.03, 1, 0.95])
    plt.savefig('eda_distribution_plot.png')
    log.info("Gráfico 'eda_distribution_plot.png' guardado.")

def plot_timeseries(df_curated, df_features):
    """
    Crea un gráfico de serie de tiempo comparando la velocidad
    instantánea (raw) con la media móvil (smoothed).
    """
    log.info("Generando gráficos de series de tiempo (Velocidad Raw vs. Suavizada)...")
    
    if df_curated.empty or df_features.empty:
        log.warning("No hay datos curados o de features para graficar series de tiempo.")
        return

    # 1. Unir los datos curados (raw) con las features (smoothed)
    # Usamos event_id como clave
    df_merged = pd.merge(
        df_curated[['event_id', 'truck_id', 'event_timestamp', 'speed_kmh']],
        df_features[['event_id', 'speed_rolling_mean_10m']],
        on='event_id'
    )
    
    if df_merged.empty:
        log.warning("El merge entre 'curated' y 'features' no produjo resultados.")
        return

    # 2. Convertir timestamps
    # --- CÓDIGO CORREGIDO ---
    df_merged['timestamp'] = pd.to_datetime(df_merged['event_timestamp'], format='ISO8601')
    df_merged = df_merged.sort_values(by='timestamp')

    # 3. Tomar un solo camión como ejemplo (el que tenga más datos)
    sample_truck_id = df_merged['truck_id'].mode()[0]
    df_sample = df_merged[df_merged['truck_id'] == sample_truck_id].copy()
    
    if df_sample.empty:
        log.warning(f"No hay datos para el camión de muestra '{sample_truck_id}'.")
        return

    log.info(f"Graficando serie de tiempo para el camión de muestra: {sample_truck_id} (N={len(df_sample)})")

    # 4. Preparar datos para melt (formato largo ideal para Seaborn)
    df_plot = df_sample.melt(
        id_vars='timestamp', 
        value_vars=['speed_kmh', 'speed_rolling_mean_10m'],
        var_name='Medición', 
        value_name='Velocidad (km/h)'
    )
    # Renombrar para leyenda
    df_plot['Medición'] = df_plot['Medición'].replace({
        'speed_kmh': 'Velocidad Instantánea (Raw)',
        'speed_rolling_mean_10m': 'Media Móvil 10min (Smoothed)'
    })

    # 5. Graficar
    plt.figure(figsize=(18, 8))
    sns.lineplot(data=df_plot, x='timestamp', y='Velocidad (km/h)', hue='Medición', style='Medición', markers=True, markersize=8)
    
    plt.title(f'Comparación de Velocidad (Raw vs. Media Móvil 10min) - Camión {sample_truck_id}', fontsize=16)
    plt.xlabel('Timestamp')
    plt.ylabel('Velocidad (km/h)')
    plt.legend(title='Medición')
    plt.xticks(rotation=30)
    
    plt.tight_layout()
    plt.savefig('eda_timeseries_plot.png')
    log.info("Gráfico 'eda_timeseries_plot.png' guardado.")

# --- Ejecución Principal ---

def main():
    log.info("Iniciando script de Exploratory Data Analysis (EDA)...")
    db = connect_to_db(MONGO_URI, MONGO_DB_NAME)
    
    data_frames = load_data(db)
    if data_frames is None:
        log.error("Fallo al cargar datos. Abortando EDA.")
        return
    
    # ... (justo después de la llamada a load_data y la verificación de None)

        # =================================================================
        # --- 💡 NUEVO: MOSTRAR MUESTRA DE DATOS FINALES ---
        # =================================================================
        
    log.info("Mostrando muestra de 'curated_events' (Resultado del Join/Transformación):")
    if not data_frames['curated'].empty:
            # Imprime las primeras 5 filas, mostrando todas las columnas
        with pd.option_context('display.max_rows', None, 'display.max_columns', None):
            print(data_frames['curated'].head())
    else:
        log.warning("'curated_events' está vacío. No hay muestra para mostrar.")

    print("\n" + "="*80 + "\n")

    log.info("Mostrando muestra de 'curated_features' (Resultado de Feature Engineering):")
    if not data_frames['features'].empty:
        print(data_frames['features'].head())
    else:
        log.warning("'curated_features' está vacío. No hay muestra para mostrar.")
        
    print("\n" + "="*80 + "\n")
        # --- FIN DEL BLOQUE NUEVO ---

    # 1. Análisis de Conteos (Imprime en consola)
    analyze_record_counts(data_frames)
    
    # 2. Análisis de Datos Faltantes (Imprime en consola)
    analyze_missing_data(data_frames['status_invalid'], data_frames['status_clean'], 'truck_status')
    analyze_missing_data(data_frames['gps_invalid'], data_frames['gps_clean'], 'truck_gps')

    # 3. Gráfico de Distribuciones (Guarda .png)
    plot_distributions(data_frames['status_invalid'], data_frames['status_clean'])
    
    # 4. Gráfico de Series de Tiempo (Guarda .png)
    plot_timeseries(data_frames['curated'], data_frames['features'])
    
    log.info("Análisis EDA completado.")
    log.info("Mostrando gráficos... (Cierra las ventanas para terminar el script)")
    
    # Muestra los gráficos generados
    plt.show()

if __name__ == "__main__":
    main()