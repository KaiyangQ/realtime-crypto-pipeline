# Real-Time Crypto Pipeline

A production-grade real-time data pipeline that monitors cryptocurrency prices, detects anomalies using statistical analysis, and sends intelligent alerts. Built with Spring Boot 3, Apache Kafka, and Kafka Streams.

## Architecture

```
┌──────────────┐     ┌─────────┐     ┌──────────────────┐     ┌───────────────┐
│   Binance    │────▶│  Kafka  │────▶│ Stream Processor  │────▶│ Alert Service │
│  WebSocket   │     │         │     │                   │     │               │
│  (Producer)  │     │         │     │ - Running stats   │     │ - Dedup logic │
└──────────────┘     └────┬────┘     │ - Z-score detect  │     │ - Slack       │
                          │          └────────┬──────────┘     └───────────────┘
                          │                   │
                     ┌────▼────┐         ┌────▼─────┐
                     │  Redis  │         │PostgreSQL│
                     │ (cache) │         │(history) │
                     └─────────┘         └────┬─────┘
                                              │
                                         ┌────▼────┐
                                         │ Grafana │
                                         │Dashboard│
                                         └─────────┘
```

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Framework | Spring Boot 3.4 + Java 21 |
| Messaging | Apache Kafka (Confluent) |
| Stream Processing | Kafka Streams |
| Database | PostgreSQL 16 (history) + Redis 7 (cache) |
| Anomaly Detection | Z-score statistical analysis |
| Alerting | Slack Webhook (dedup: 5min cooldown) |
| Monitoring | Prometheus + Grafana |
| Containerization | Docker Compose |
| CI/CD | GitHub Actions |

## Microservices

| Service | Port | Description |
|---------|------|-------------|
| **producer** | 8081 | Connects to Binance WebSocket, publishes BTC/ETH/SOL prices to Kafka |
| **stream-processor** | 8082 | Kafka Streams windowed aggregation, Z-score anomaly detection, persists to PostgreSQL + Redis |
| **alert-service** | 8083 | Consumes anomaly events, deduplicates, sends Slack/email alerts |
| **api-service** | 8080 | REST API for dashboard queries (latest prices, history, anomalies) |

## Quick Start

### Prerequisites
- Java 21
- Maven 3.9+
- Docker + Docker Compose

### 1. Start Infrastructure

```bash
docker compose up -d
```

This starts Kafka, PostgreSQL, Redis, Prometheus, and Grafana.

### 2. Build

```bash
mvn clean package -DskipTests
```

### 3. Run Services

```bash
# Terminal 1
java -jar producer/target/producer-1.0.0.jar

# Terminal 2
java -jar stream-processor/target/stream-processor-1.0.0.jar

# Terminal 3
java -jar alert-service/target/alert-service-1.0.0.jar

# Terminal 4
java -jar api-service/target/api-service-1.0.0.jar
```

### 4. Verify

```bash
# Latest prices (from Redis cache)
curl http://localhost:8080/api/prices/latest

# BTC price history
curl http://localhost:8080/api/prices/BTCUSDT?limit=10

# Recent anomalies
curl http://localhost:8080/api/anomalies
```

### 5. Grafana Dashboard

Open http://localhost:3001 (admin/admin), add PostgreSQL as data source, and create panels for real-time price charts and anomaly markers.

## Anomaly Detection

Uses a sliding window Z-score approach:

1. Maintain rolling window of last 100 prices per symbol
2. Compute mean and standard deviation
3. Calculate Z-score: `(current_price - mean) / stddev`
4. If `|Z-score| > 2.5` → flag as anomaly (SPIKE or DROP)
5. Alert deduplication: same symbol+type suppressed for 5 minutes

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/health` | Health check |
| GET | `/api/prices/latest` | Latest cached prices (Redis) |
| GET | `/api/prices/{symbol}` | Price history (PostgreSQL) |
| GET | `/api/anomalies` | Recent anomaly events |
| GET | `/api/anomalies/{symbol}` | Anomalies for specific symbol |

## Testing

```bash
mvn test
```

Unit tests cover: PriceWindow statistics, alert deduplication logic.

## Project Structure

```
realtime-crypto-pipeline/
├── common/              # Shared DTOs (CryptoPrice, AnomalyEvent)
├── producer/            # Binance WebSocket → Kafka producer
├── stream-processor/    # Kafka Streams aggregation + anomaly detection
├── alert-service/       # Alert routing with deduplication
├── api-service/         # REST API for dashboards
├── docker-compose.yml   # Kafka, PostgreSQL, Redis, Prometheus, Grafana
├── init.sql             # Database schema
├── prometheus.yml       # Metrics scrape config
└── .github/workflows/   # CI pipeline
```
