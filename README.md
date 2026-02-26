# Distributed Logging System

A production-grade distributed logging framework built with Spring Boot, Kafka, Apache Flink, and the ELK Stack (Elasticsearch, Kibana). This system provides end-to-end log traceability across microservices using Correlation IDs.

## 🚀 Overview

The Distributed Logging System is designed to handle high-volume log streams from multiple microservices. It ensures that logs are:
- **Structured**: Generated as JSON for easy parsing.
- **Traceable**: Linked across services via unique `correlationId`.
- **Reliable**: Buffered in Kafka to handle spikes and prevent data loss.
- **Searchable**: Indexed in Elasticsearch for sub-second querying and visualization in Kibana.

## 🏗️ Architecture

```mermaid
graph LR
    App1["api-gateway"] -- "Write JSON" --> Disk1[("/logs/api-gateway.json")]
    App2["order-service"] -- "Write JSON" --> Disk2[("/logs/order-service.json")]
    
    FB[Fluent Bit] -- "Tail & Parse" --> Disk1
    FB -- "Tail & Parse" --> Disk2
    
    FB -- "Producer" --> Kafka["Kafka (app-logs topic)"]
    
    Flink["Flink Processor"] -- "Consumer" --> Kafka
    Flink -- "Index" --> ES["Elasticsearch"]
    
    Kibana["Kibana UI"] -- "Query" --> ES
```

1.  **Apps**: Services use a custom Spring Boot Starter to write structured JSON logs to a shared volume.
2.  **Fluent Bit**: Collects logs from the shared volume and streams them to Kafka.
3.  **Kafka**: Acts as a distributed message buffer.
4.  **Apache Flink**: Consumes logs from Kafka, processes/enriches them, and sinks them to Elasticsearch.
5.  **ELK Stack**: Provides storage (Elasticsearch) and visualization (Kibana).

## 🛠️ Tech Stack

- **Java 21**: Core programming language.
- **Spring Boot 3.2.1**: Framework for microservices (`api-gateway`, `order-service`).
- **Spring Cloud 2023.0.0**: Gateway and service orchestration.
- **Apache Kafka 3.6.1**: Fault-tolerant message broker.
- **Apache Flink 2.0.0**: Stream processing engine.
- **ELK Stack 7.17.10**: Elasticsearch (search) and Kibana (visualization).
- **Fluent Bit 2.2**: Log collector and forwarder.
- **Docker & Docker Compose**: Containerization and orchestration.

## 📦 Project Structure

- `distributed-logger-spring-boot-starter`: Custom starter for structured logging and correlation ID propagation.
- `api-gateway`: Spring Cloud Gateway with logging integration.
- `order-service`: Sample backend service demonstrating distributed logging.
- `log-processor`: Flink job for real-time log ingestion and processing.
- `docker/`: Contains configurations for the entire infrastructure.

## ⚙️ Setup & Installation

### Prerequisites
- [Docker](https://www.docker.com/products/docker-desktop/) & [Docker Compose](https://docs.docker.com/compose/)
- [Java 21 SDK](https://www.oracle.com/java/technologies/downloads/#java21)
- [Maven 3.9+](https://maven.apache.org/download.cgi)

### Steps
1.  **Clone the Repository**:
    ```bash
    git clone <repository-url>
    cd distributed-logger
    ```

2.  **Build the Project**:
    ```bash
    mvn clean package -DskipTests
    ```

3.  **Start the Infrastructure**:
    ```bash
    cd docker
    docker compose up -d --build
    ```

4.  **Verify Services**:
    - **API Gateway**: `http://localhost:9080`
    - **Flink Dashboard**: `http://localhost:9082`
    - **Kibana**: `http://localhost:5601`
    - **Elasticsearch**: `http://localhost:9200`

## 🧪 Testing the Flow

1.  **Generate Traffic**:
    ```bash
    curl http://localhost:9080/order/123
    ```
2.  **Check Correlation ID**: Look for `X-Correlation-ID` in the response headers.
3.  **View Logs in Kibana**:
    - Go to **Kibana** > **Stack Management** > **Index Patterns**.
    - Create a pattern `logs-*` with `@timestamp` as the time field.
    - Go to **Discover** to see your logs across services!
