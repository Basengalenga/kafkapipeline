# Feature Dictionary

| Nombre de la Característica | Tipo | Descripción | Lógica de Cálculo |
| :--- | :--- | :--- | :--- |
| `time_since_last_event_sec` | Numérico (float) | **Tiempo entre eventos (Inter-arrival time).** Mide los segundos transcurridos desde el evento anterior *para el mismo camión*. | `current_timestamp` - `previous_event_timestamp` |
| `speed_rolling_mean_10m` | Numérico (float) | **Media móvil de velocidad (10 min).** La velocidad promedio del camión, calculada usando todos sus eventos en los últimos 10 minutos. | `AVG(speed_kmh)` para todos los eventos donde `timestamp` está en `[T-10m, T]` |
| `speed_rate_of_change` | Numérico (float) | **Tasa de cambio de velocidad.** Mide la aceleración o desaceleración (en km/h) desde el evento immediately anterior. | `current_speed_kmh` - `previous_speed_kmh` |
| `is_stopped_with_cargo` | Booleano (bool) | **Bandera: Detenido con Carga.** Una bandera contextual que es `True` si el camión reporta estar "detenido" Y su velocidad es 0 Y tiene carga. | `(status == 'detenido') AND (speed_kmh == 0) AND (cargo_weight_kg > 100)` |
| `is_engine_temp_anomaly` | Booleano (bool) | **Bandera: Anomalía de Temperatura.** Una bandera de anomalía basada en la desviación estándar. Es `True` si el Z-score (calculado en el paso anterior) es extremo. | `abs(engine_temp_c_z_score) > 2.5` |
