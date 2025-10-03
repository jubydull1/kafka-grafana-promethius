# Kafka Spring Boot Starter with Docker, Redpanda, Kafka Streams, Prometheus, Grafana, and Alertmanager

A complete starter project demonstrating **event-driven microservices** with **Spring Boot** and **Kafka Streams**, containerized with Docker Compose, and monitored via **Prometheus**, **Grafana**, and **Alertmanager**.

---

## ✨ Features

- **Producer / Consumer**: Spring Boot REST API to produce JSON messages and a Kafka consumer to read them.
- **Kafka Streams**: 
  - Reads from `demo-topic`
  - Transforms values to uppercase → writes to `demo-topic-processed`
  - Counts messages in 1-minute tumbling windows → writes to `demo-topic-counts`
- **Broker**: [Redpanda](https://redpanda.com/) (Kafka-API compatible, no ZooKeeper required).
- **Observability**: 
  - Spring Boot Actuator + Prometheus metrics
  - Grafana dashboards (pre-provisioned)
  - Alertmanager for Slack/email alerts
- **kafka-exporter**: Consumer lag & topic metrics.

---

## 🚀 Quickstart

Clone and start everything with Docker Compose:

```bash
docker compose down -v      # clean slate (optional)
docker compose up --build
```

### Produce a message
```bash
curl -X POST http://localhost:8080/api/messages \
  -H 'Content-Type: application/json' \
  -d '{"message":"hello-kafka"}'
```

### Observe the results
Consume messages directly from Redpanda:

```bash
# Uppercased results
docker exec -it redpanda bash -lc 'rpk topic consume demo-topic-processed -n 1 --brokers localhost:9092'

# Windowed counts
docker exec -it redpanda bash -lc 'rpk topic consume demo-topic-counts -n 1 --brokers localhost:9092'
```

---

## 📊 Monitoring & Dashboards

- **Prometheus**: [http://localhost:9090](http://localhost:9090)  
- **Grafana**: [http://localhost:3000](http://localhost:3000)  
  - Login: `admin` / `admin`  
  - Dashboard: **Spring + Kafka (Starter)**
- **Alertmanager**: [http://localhost:9093](http://localhost:9093)

Spring Boot exposes metrics at `/actuator/prometheus`.

---

## 🛠 Project Structure

```
.
├─ docker-compose.yml
├─ Dockerfile
├─ pom.xml
├─ src/main/java/com/example/kafkastarter/
│  ├─ KafkaStarterApplication.java
│  ├─ config/KafkaConfig.java
│  ├─ messaging/{MessagePayload, ProducerService, ConsumerListener}.java
│  └─ streams/StreamsTopology.java
├─ src/main/resources/application.yml
├─ prometheus/{prometheus.yml, alerts.yml}
├─ grafana/provisioning/{datasources, dashboards, dashboards/json/*.json}
└─ alertmanager/alertmanager.yml
```

---

## ⚙️ Configuration

### Spring Boot
`application.yml`:
```yaml
spring:
  kafka:
    bootstrap-servers: kafka:9092
    consumer.group-id: demo-consumer-group
    streams.application-id: demo-streams
management.endpoints.web.exposure.include: health,info,prometheus
```

### Prometheus
Configured to scrape:
- `app:8080/actuator/prometheus`
- `kafka-exporter:9308`

### Grafana
Pre-provisioned with Prometheus datasource and starter dashboard.

### Alertmanager
- Rules in `prometheus/alerts.yml` include:
  - AppDown
  - High CPU / Heap
  - HTTP 5xx
  - High consumer lag
- To enable Slack alerts:
  ```bash
  cp .env.sample .env
  # edit .env and set SLACK_WEBHOOK_URL
  ```

---

## 🧪 Local Build (without Docker)

```bash
mvn -DskipTests package spring-boot:repackage
java -jar target/kafka-starter-0.0.1-SNAPSHOT.jar
```

---

## 🩺 Troubleshooting

- **`no main manifest attribute`**  
  Ensure Maven runs `spring-boot:repackage` (see Dockerfile or `pom.xml` plugin executions).

- **`StreamsBuilder bean could not be found`**  
  - Add `@EnableKafkaStreams` on config class  
  - Ensure `org.apache.kafka:kafka-streams` is in `pom.xml`  
  - Set `spring.kafka.streams.application-id`

- **Redpanda marked unhealthy**  
  - First boot may take ~30–90s  
  - Increase healthcheck retries, or remove `condition: service_healthy` and let the app retry.

- **Exporter image not found**  
  Use:  
  ```yaml
  image: danielqsj/kafka-exporter:latest
  ```

---

## 📌 Tech Stack Versions

- Java 17, Spring Boot 3.3.x
- Redpanda `latest` (Kafka API compatible)
- Prometheus / Grafana / Alertmanager `latest`
- kafka-exporter: `danielqsj/kafka-exporter:latest`

---

## 🤝 Contributing

1. Fork & clone
2. Create feature branch (`git checkout -b feature/my-feature`)
3. Commit changes (`git commit -m 'feat: add my feature'`)
4. Push branch (`git push origin feature/my-feature`)
5. Open a PR 🚀

---

## 📜 License

MIT License. See [LICENSE](LICENSE) for details.
