# Bahamas Maritime Analytics Platform

A PySpark and Delta Lake powered maritime analytics platform designed to simulate operational intelligence for ports, shipping routes, and vessel activity across The Bahamas.

This project explores how modern Data Engineering concepts such as Structured Streaming, Delta Lake, windowed aggregations, and stateful streaming can be applied to real-world maritime and logistics scenarios.

The platform ingests simulated vessel telemetry and shipping records, transforms and enriches the data using PySpark, and generates near real-time analytics focused on fuel efficiency, weather impacts, route delays, and port activity.

---

# Project Objectives

This project was built to:

* Simulate a modern maritime analytics pipeline
* Practice enterprise Data Engineering workflows using PySpark
* Explore real-time operational intelligence concepts
* Apply Bronze/Silver/Gold Lakehouse architecture
* Demonstrate Structured Streaming and Delta Lake concepts
* Analyze route efficiency, delays, and fuel consumption
* Build hands-on experience aligned with the Databricks Certified Data Engineer Associate certification

---

# Tech Stack

* Python
* PySpark
* Delta Lake
* Structured Streaming
* Spark SQL
* Delta-Spark
* CSV-based streaming ingestion

---

# Architecture

```text
Streaming Vessel Data
          ↓
Structured Streaming Ingestion
          ↓
Bronze Layer (Raw Data)
          ↓
Silver Layer (Cleaned + Enriched Data)
          ↓
Gold Layer (Business Aggregations)
          ↓
Operational Intelligence Metrics
```

---

# Features

## Batch ETL Pipeline

* Explicit schema enforcement
* Raw CSV ingestion
* Data cleansing and validation
* Duplicate handling
* Fuel efficiency calculations
* Voyage duration calculations
* Delta Lake persistence

## Streaming Pipeline

* Structured Streaming ingestion
* Stateful aggregations
* Windowed analytics
* Watermarking support
* Checkpoint fault tolerance
* Real-time operational metrics

## Business Intelligence Metrics

* Average delays by weather condition
* Route delay analysis
* Fuel consumption analytics
* Fuel efficiency calculations
* Port traffic monitoring
* Weather impact analysis

---

# Project Structure

```text
bahamas-maritime-analytics/
│
├── data/
│   └── vessel_logs.csv
│
├── streaming_data/
│   └── incoming vessel event files
│
├── scripts/
│   ├── maritime_etl.py
│   └── streaming_maritime.py
│
├── output/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── checkpoints/
│
└── README.md
```

---

# Data Pipeline Layers

## Bronze Layer

Raw ingestion layer containing unprocessed vessel telemetry and shipping records.

Examples:

* Vessel IDs
* Ports
* Cargo types
* Fuel consumption
* Weather conditions
* Delay metrics

## Silver Layer

Cleaned and enriched data layer.

Transformations include:

* Timestamp conversion
* Data quality filtering
* Duplicate removal
* Voyage duration calculations
* Fuel efficiency metrics

## Gold Layer

Business-ready analytics and aggregations.

Examples:

* Route performance
* Average delays
* Weather-based analytics
* Fuel consumption summaries
* Port traffic insights

---

# Streaming Analytics

The platform simulates live vessel event ingestion using Spark Structured Streaming.

Streaming features implemented:

* Event-time processing
* Watermarks
* Windowed aggregations
* Stateful streaming
* Streaming checkpoints
* Real-time console analytics

Example use case:

```text
Average shipping delays by weather condition every 10 minutes.
```

---

# Sample Insights

The platform can help answer operational questions such as:

* Which weather conditions produce the worst shipping delays?
* Which routes consume the most fuel?
* Which ports experience the highest congestion?
* Which shipping routes are most fuel efficient?
* How do storms impact operational performance?

---

# Example Streaming Output

```text
+-----------------+---------+
|weather_condition|avg_delay|
+-----------------+---------+
|Storm            |90.0     |
|Rain             |55.0     |
|Clear            |16.0     |
|Cloudy           |18.0     |
+-----------------+---------+
```

---

# Concepts Practiced

This project explores several concepts aligned with enterprise Data Engineering workflows and the Databricks ecosystem:

* PySpark DataFrames
* Transformations vs Actions
* Delta Lake
* Structured Streaming
* Windowed Aggregations
* Watermarking
* Checkpointing
* Stateful Processing
* Event-Time Analytics
* Caching
* Spark Execution Plans
* Partitioning
* Bronze/Silver/Gold Architecture

---

# Future Enhancements

Potential next steps for the platform:

* Delta MERGE and UPSERT operations
* Auto Loader ingestion
* Kafka integration
* Power BI dashboards
* dbt transformations
* Airflow orchestration
* Predictive analytics models
* Vessel anomaly detection
* Route optimization recommendations
* Real-time monitoring dashboards

---

# Why This Project Matters

The Bahamas relies heavily on maritime transportation, shipping logistics, imports, and inter-island trade.

This project explores how modern data infrastructure and analytics engineering concepts can improve:

* Operational visibility
* Route optimization
* Fuel efficiency
* Delay forecasting
* Port intelligence
* Logistics decision-making

The broader vision is to demonstrate how real-time analytics systems can support infrastructure intelligence and data-driven operational planning.

---

# Author

Brandan Pratt

Software Engineer | Data Engineering Enthusiast

Focused on building modern data platforms, operational analytics systems, and infrastructure intelligence solutions.
