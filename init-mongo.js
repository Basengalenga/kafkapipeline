print('🚀 Iniciando configuración de MongoDB para el Proyecto de Camiones (Trucking)...');
print('Este script se ejecuta automáticamente al iniciar MongoDB por primera vez.');

// ==================================================================================
// 1. ESPERAR A QUE EL SERVIDOR MONGOD ESTÉ LISTO
// ==================================================================================
print("Esperando a que el servidor MongoDB esté listo para aceptar conexiones...");
let retries = 10;
let connected = false;

while (retries > 0) {
  try {
    db.adminCommand('ping');
    connected = true;
    print("✅ Conexión exitosa al servidor MongoDB.");
    break;
  } catch (e) {
    print(`Esperando... (${retries} intentos restantes). Error: ${e.message}`);
    retries--;
    sleep(2000);
  }
}

if (!connected) {
  print("❌ No se pudo conectar a MongoDB después de varios intentos. Abortando init-mongo.js.");
  quit(1);
}

// ==================================================================================
// 2. INICIAR REPLICA SET (usando hostname interno correcto)
// ==================================================================================
print('Iniciando Replica Set "rs0"...');

try {
  const status = rs.status();
  if (status && status.ok) {
    print("Replica Set ya está iniciado.");
  }
} catch (e) {
  if (e.codeName === 'NotYetInitialized') {
    // 🚨 Este cambio es CRÍTICO:
    // usamos el nombre REAL del host interno del contenedor, que es "localhost"
    print("Iniciando nuevo Replica Set 'rs0'...");
    rs.initiate({
      _id: "rs0",
      members: [{ _id: 0, host: "localhost:27017" }]
    });
    print("Replica Set iniciado correctamente.");
  } else {
    print("Error al verificar estado del Replica Set:", e.message);
  }
}

print("Esperando a que el nodo sea PRIMARY...");
while (!rs.isMaster().ismaster) {
  sleep(1000);
}
print("✅ Nodo es PRIMARY. Listo para configurar la base de datos.");

db = db.getSiblingDB('truck_data_db');
print('Cambiado a la base de datos: truck_data_db');

// ==================================================================================
// 4. CREAR COLECCIONES E ÍNDICES DEL PROYECTO
// ==================================================================================
print('Creando colección: status_clean');
db.createCollection('status_clean');
db.status_clean.createIndex({ "event_id": 1 }, { unique: true });

print('Creando colección: gps_clean');
db.createCollection('gps_clean');
db.gps_clean.createIndex({ "truck_id": 1, "timestamp": -1 }, { name: "idx_truck_time" });

print('Creando colección: sensors_clean');
db.createCollection('sensors_clean');
db.sensors_clean.createIndex({ "truck_id": 1, "timestamp": -1 }, { name: "idx_truck_time" });

print('Creando colecciones de descarte (invalid)...');
db.createCollection('status_invalid');
db.createCollection('gps_invalid');
db.createCollection('sensors_invalid');

print('Creando colección: curated_events');
db.createCollection('curated_events');
db.curated_events.createIndex({ "truck_id": 1, "event_timestamp": -1 }, { name: "idx_truck_event_time" });

print('Creando colección: curated_features');
db.createCollection('curated_features');
db.curated_features.createIndex({ "truck_id": 1, "timestamp": -1 }, { name: "idx_truck_time" });

print('✅ Colecciones e índices creados exitosamente.');

// ==================================================================================
// 5. RESUMEN FINAL
// ==================================================================================
print('\n📊 Resumen de configuración:');
print(' - Base de datos: truck_data_db');
print(' - Colecciones creadas: ~7');
print('\n✅ MongoDB inicializado correctamente para el proyecto de Camiones!\n');


