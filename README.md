<div align="center">

# 🚛 Real-Time Data Cleaning Pipeline
### Apache Kafka + MongoDB + Python

<img src="https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apache-kafka&logoColor=white" alt="Kafka"/>
<img src="https://img.shields.io/badge/MongoDB-47A248?style=for-the-badge&logo=mongodb&logoColor=white" alt="MongoDB"/>
<img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
<img src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker"/>

---

**End-to-end pipeline to ingest, clean, transform, and enrich real-time truck telemetry data streams**

</div>

---

## 📋 Table of Contents

- [Pipeline Architecture](#-pipeline-architecture)
- [Producer Overview](#-1-dirty-data-producer-overview)
- [Cleaning Rules](#-2-cleaning-rules-and-assumptions)
- [Transformation & Feature Engineering](#-3-transformation-and-feature-engineering-logic)
- [Data Quality Summary](#-4-data-quality-summary-before-vs-after)
- [MongoDB Collections](#-5-mongodb-collections-overview)
- [Execution Instructions](#-6-execution-instructions)
- [Analysis Results](#-7-exploratory-data-analysis-eda-results)

---

## 🏗️ Pipeline Architecture

```mermaid
graph LR
    A[Dirty Producer] -->|Kafka Topics| B[Cleaning Consumer]
    B --> C[MongoDB Clean/Invalid]
    C -->|Change Stream| D[Transform Pipeline]
    D --> E[MongoDB Curated Events]
    E -->|Change Stream| F[Feature Pipeline]
    F --> G[MongoDB Curated Features]
```

<details>
<summary><b>Detailed Diagram</b></summary>

```
[Dirty Producer] -> [Kafka Topics] -> [Cleaning Consumer] -> [MongoDB (Clean/Invalid)]
                                                                    |
                                                                    v (Change Stream)
                                            [Transform Pipeline] -> [MongoDB (Curated Events)]
                                                                    |
                                                                    v (Change Stream)
                                             [Feature Pipeline] -> [MongoDB (Curated Features)]
```

</details>

---

## ✅ 1. Dirty Data Producer Overview

<div align="center">
<table>
<tr>
<td align="center">📁</td>
<td><code>producer/dirty_producer.py</code></td>
</tr>
<tr>
<td align="center">📊</td>
<td>Simulates a truck fleet emitting telemetry</td>
</tr>
<tr>
<td align="center">📡</td>
<td>Three topics: <code>truck_gps</code>, <code>truck_sensors</code>, <code>truck_status</code></td>
</tr>
</table>
</div>

### 🔴 Intentionally Introduced Quality Issues

<table>
<thead>
<tr>
<th>Error Type</th>
<th>Description</th>
<th>Example</th>
</tr>
</thead>
<tbody>
<tr>
<td><b>Missing Fields</b></td>
<td>Records without critical fields</td>
<td><code>latitude</code>, <code>fuel_level_percent</code>, <code>driver_id</code></td>
</tr>
<tr>
<td><b>Inconsistent Formats</b></td>
<td>Timestamps in multiple formats</td>
<td>ISO 8601, Unix epoch, <code>dd/mm/YYYY</code>, <code>"Not available"</code></td>
</tr>
<tr>
<td><b>Inconsistent Capitalization</b></td>
<td>Categorical fields without standards</td>
<td><code>'en_ruta'</code>, <code>'EN_RUTA'</code>, <code>' EN_RUTA '</code></td>
</tr>
<tr>
<td><b>Inconsistent Units</b></td>
<td>Mixed measurement systems</td>
<td><code>'kg'</code>, <code>'lbs'</code>, <code>'Libras'</code>, <code>'kilogramos'</code></td>
</tr>
<tr>
<td><b>Corrupted Types</b></td>
<td>Numeric data as strings</td>
<td><code>"ochenta"</code>, <code>"90 C"</code></td>
</tr>
<tr>
<td><b>Duplicate Events</b></td>
<td>Duplicate <code>event_id</code></td>
<td>Consumer idempotency test</td>
</tr>
</tbody>
</table>

---

## ✅ 2. Cleaning Rules and Assumptions

<div align="center">
<table>
<tr>
<td align="center">📁</td>
<td><code>consumer/cleaning_consumer.py</code></td>
</tr>
<tr>
<td align="center">🔧</td>
<td><code>consumer/utils/quality_checks.py</code></td>
</tr>
</table>
</div>

### 🎯 Main Assumptions

> **Critical vs. Non-Critical**
> 
> Certain fields are considered critical. If a critical field is missing (e.g., `timestamp`, `truck_id`), the entire record is discarded. If a non-critical field is missing (e.g., `speed_kmh`), it is imputed.

> **Audit Trail (Dead-Letter Queue)**
> 
> No data is silently deleted. Every discarded record is routed to an `_invalid` collection for later auditing.

### 🧹 Applied Cleaning Rules

<table>
<thead>
<tr>
<th width="30%">Rule</th>
<th width="70%">Implementation</th>
</tr>
</thead>
<tbody>
<tr>
<td><b>⏱️ Timestamps</b></td>
<td>All known formats are parsed. If parsing fails → <code>_invalid</code></td>
</tr>
<tr>
<td><b>🔄 Duplicates</b></td>
<td>Unique index on <code>event_id</code>. MongoDB automatically rejects duplicates</td>
</tr>
<tr>
<td><b>🔤 Normalization</b></td>
<td>
• All IDs → <code>.lower().strip()</code><br>
• <code>status</code> → clean set (e.g., <code>'EN_RUTA'</code> → <code>'en_ruta'</code>)
</td>
</tr>
<tr>
<td><b>📏 Range Validation</b></td>
<td>
• <code>speed_kmh</code>: 0-200<br>
• <code>latitude</code>: -90 to 90<br>
• Out of range → <code>null</code>
</td>
</tr>
<tr>
<td><b>🔢 Imputation</b></td>
<td>
• Missing <code>driver_id</code> → <code>'desconocido'</code><br>
• Missing <code>speed_kmh</code> → <code>0</code>
</td>
</tr>
<tr>
<td><b>⚖️ Unit Conversion</b></td>
<td>All weights → <code>cargo_weight_kg</code>. Unknown unit → <code>null</code></td>
</tr>
</tbody>
</table>

---

## ✅ 3. Transformation and Feature Engineering Logic

### 🔄 1. Transformation (`transform_pipeline.py`)

<table>
<tr>
<td width="20%" align="center"><b>🎯 Trigger</b></td>
<td><code>.watch()</code> on <code>status_clean</code> (MongoDB Change Streams)</td>
</tr>
<tr>
<td align="center"><b>🔗 Logic</b></td>
<td>Real-time AS-OF join: finds the most recent record from <code>gps_clean</code> and <code>sensors_clean</code> for the same <code>truck_id</code></td>
</tr>
<tr>
<td align="center"><b>📊 Enrichment</b></td>
<td>Calculates <code>value_delta</code> and <code>z_score</code> (e.g., <code>engine_temp_c_z_score</code>)</td>
</tr>
<tr>
<td align="center"><b>💾 Output</b></td>
<td>Unified document → <code>curated_events</code></td>
</tr>
</table>

### ⚙️ 2. Feature Engineering (`feature_engineering.py`)

<table>
<tr>
<td width="20%" align="center"><b>🎯 Trigger</b></td>
<td><code>.watch()</code> on <code>curated_events</code></td>
</tr>
<tr>
<td align="center"><b>🧠 Logic</b></td>
<td>Historical query of <code>curated_events</code> to calculate features based on truck history</td>
</tr>
<tr>
<td align="center"><b>💾 Output</b></td>
<td>New features → <code>curated_features</code></td>
</tr>
</table>

#### 📌 Created Features

| Feature | Description |
|---------|-------------|
| `time_since_last_event_sec` | Time (seconds) since the previous event |
| `speed_rolling_mean_10m` | Average speed over the last 10 minutes |
| `speed_rate_of_change` | Acceleration/deceleration since the previous event |
| `is_stopped_with_cargo` | Flag: `status == 'detenido'` + `speed == 0` + `cargo > 100kg` |
| `is_engine_temp_anomaly` | Flag: `abs(z_score) > 2.5` |

> 📖 **Complete Dictionary:** See `reports/features_dictionary.md`

---

## ✅ 4. Data Quality Summary (Before vs. After)

<div align="center">

### 📊 Processed Records Summary

</div>

The pipeline **successfully discarded over 30%** of incoming data that did not meet quality rules.

```
============================================================
--- Record Summary (Cleaned vs. Discarded) ---
| Topic          | Total Processed | Cleaned    | Discarded    |
|----------------|-----------------|------------|--------------|
| truck_gps      | 276             | 170        | 106          | 38.4%
| truck_sensors  | 276             | 183        | 93           | 33.7%
| truck_status   | 221             | 139        | 82           | 37.1%
============================================================
```

### 📉 Example: Missing Data in `truck_gps`

<table>
<tr>
<th width="50%">❌ Before (Discarded Data)</th>
<th width="50%">✅ After (Clean Data)</th>
</tr>
<tr>
<td valign="top">

**`gps_invalid` (N=106)**

```
Field       Missing     %
timestamp       44    41.5%
latitude        19    17.9%
speed_kmh        4     3.8%
```

High rate of null values in critical fields

</td>
<td valign="top">

**`gps_clean` (N=170)**

```
Field       Missing     %
(No missing data)
```

✨ **No null values** in main fields

Validation and imputation rules worked correctly

</td>
</tr>
</table>

---

## ✅ 5. MongoDB Collections Overview

<div align="center">

### 🗄️ Structure of `truck_data_db`

</div>

<table>
<thead>
<tr>
<th width="30%">Collection</th>
<th width="70%">Purpose</th>
</tr>
</thead>
<tbody>
<tr>
<td><code>[topic]_clean</code></td>
<td>
<b>Source of Truth</b><br>
Storage of clean, validated, and standardized data<br>
<i>Examples: <code>gps_clean</code>, <code>sensors_clean</code>, <code>status_clean</code></i>
</td>
</tr>
<tr>
<td><code>[topic]_invalid</code></td>
<td>
<b>Dead-Letter Queue</b><br>
Stores records that failed validation for later auditing<br>
<i>Examples: <code>gps_invalid</code>, <code>sensors_invalid</code>, <code>status_invalid</code></i>
</td>
</tr>
<tr>
<td><code>curated_events</code></td>
<td>
<b>Fact Table</b><br>
Unified records after real-time join, enriched with metrics (Z-score, deltas)
</td>
</tr>
<tr>
<td><code>curated_features</code></td>
<td>
<b>ML-Ready Table</b><br>
Complex engineered features (rolling means, rates of change) linked to <code>event_id</code>
</td>
</tr>
</tbody>
</table>

---

## ✅ 6. Execution Instructions

### 📋 Prerequisites

<table>
<tr>
<td>🐳</td>
<td><b>Docker</b> and <b>Docker Compose</b></td>
<td><code>docker compose</code> command</td>
</tr>
<tr>
<td>🐍</td>
<td><b>Python 3.10+</b></td>
<td></td>
</tr>
<tr>
<td>📦</td>
<td><b>Dependencies</b></td>
<td><code>pip install -r requirements.txt</code></td>
</tr>
</table>

### 🚀 Pipeline Execution

#### **Step 1:** Start Infrastructure

```bash
# Terminal 1
docker compose up -d --build
```

> ⏳ Wait **30-60 seconds** for services to stabilize

#### **Step 2:** Start Producer

```bash
# Terminal 2
python producer/dirty_producer.py
```

> 📡 Generates and sends "dirty" data to Kafka

#### **Step 3:** Start Cleaner

```bash
# Terminal 3
python consumer/cleaning_consumer.py
```

> 🧹 Reads from Kafka, cleans data, and saves to MongoDB (`_clean` / `_invalid`)

#### **Step 4:** Start Transformer

```bash
# Terminal 4
python consumer/transform_pipeline.py
```

> 🔄 Watches `status_clean` and creates `curated_events`

#### **Step 5:** Start Feature Engineer

```bash
# Terminal 5
python consumer/feature_engineering.py
```

> ⚙️ Watches `curated_events` and creates `curated_features`

### 🔍 Verification and Monitoring

<div align="center">

| Service | URL | Description |
|----------|-----|-------------|
| **Kafka UI** | [`http://localhost:8080`](http://localhost:8080) | Raw data in topics |
| **Mongo Express** | [`http://localhost:8081`](http://localhost:8081) | Database explorer |

</div>

---

## ✅ 7. Exploratory Data Analysis (EDA) Results

> 📁 **Script:** `notebooks/exploration.py`  
> 📊 **Output:** `reports/visuals/`

### 📊 Visual Results

Below are the key visualizations generated from the data quality analysis:

---

#### 📈 Chart 1: Speed Comparison (Raw vs. Cleaned)

<div align="center">

**Time Series Analysis: Speed Over Time**

![Speed Comparison](eda_timeseries_plot.png)

</div>

<table>
<tr>
<th width="30%">Series</th>
<th width="70%">Description</th>
</tr>
<tr>
<td>🔵 <b>Raw Speed</b></td>
<td>Unprocessed <code>speed_kmh</code> data as received from producers. Contains noise, outliers, and inconsistent values</td>
</tr>
<tr>
<td>🟢 <b>Cleaned Speed</b></td>
<td>Validated and normalized <code>speed_kmh</code> after applying range validation (0-200 km/h), imputation, and outlier removal</td>
</tr>
</table>

> 💡 **Insight:** The cleaned data shows more consistent patterns with outliers removed and missing values properly imputed. This demonstrates the effectiveness of the validation rules in removing unrealistic speed values while preserving legitimate data trends.

---

#### 📊 Chart 2: Cargo Weight Distribution Analysis

<div align="center">

**Statistical Distribution: Histogram & Box Plot**

![Cargo Weight Distribution](eda_distribution_plot.png)

</div>

<table>
<tr>
<th width="30%">Visualization</th>
<th width="70%">Description</th>
</tr>
<tr>
<td>📊 <b>Histogram</b></td>
<td>Frequency distribution of <code>cargo_weight_kg</code> after unit standardization. Shows the most common cargo weight ranges across the fleet</td>
</tr>
<tr>
<td>📦 <b>Box Plot</b></td>
<td>Statistical summary displaying median, quartiles, and outliers. Helps identify unusual cargo loads that may require attention</td>
</tr>
</table>

> 💡 **Insight:** After converting all weight units to kg (from lbs, libras, kilogramos), we obtain a unified distribution that reveals the typical cargo load patterns. The box plot identifies potential overloading scenarios, which is critical for fleet management and safety compliance.

---

<div align="center">

### 🎯 Pipeline Successfully Completed

**Raw Data → Cleaning → Transformation → ML-Ready Features**

---

[![Made with Python](https://img.shields.io/badge/Made%20with-Python-blue?style=flat-square&logo=python)](https://www.python.org/)
[![Powered by Kafka](https://img.shields.io/badge/Powered%20by-Kafka-black?style=flat-square&logo=apache-kafka)](https://kafka.apache.org/)
[![Database MongoDB](https://img.shields.io/badge/Database-MongoDB-green?style=flat-square&logo=mongodb)](https://www.mongodb.com/)

</div>