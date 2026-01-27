# Streaming Weather Data Pipeline

Real-time streaming data pipeline using live weather data.

## Tech Stack
- **Apache Kafka** – Real-time data ingestion
- **Apache Spark (Structured Streaming)** – Stream processing
- **Delta Lake** – ACID-compliant storage layer
- **MinIO** – S3-compatible object storage
- **Spark SQL** – Data verification & analytics
- **Docker & WSL** – Local infrastructure setup


## Flow
Weather API
↓
Kafka Producer
↓
Kafka Topic
↓
Spark Structured Streaming
↓
Delta Lake (MinIO / S3)

## Data Flow
1. Live weather data is fetched from a public Weather API.
2. Events are published to a Kafka topic.
3. Spark Structured Streaming consumes the Kafka stream.
4. Data is processed and written in **Delta format**.
5. Delta tables are stored in **MinIO** for durability and scalability.
6. Data can be queried using **Spark SQL**.

## Use Case
Live monitoring of temperature and wind speed across cities.
    