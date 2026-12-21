# Kafka Producer Example

A Spring Boot REST application that publishes string and `Customer` messages to Apache Kafka.

## Requirements

- Docker with the Docker Compose plugin
- Java 17 or later

The Compose file uses **Apache Kafka 4.3.1** (`apache/kafka:4.3.1`) in single-node KRaft mode, so ZooKeeper is not required. The Spring Boot application uses Spring Boot 4.2.1 and connects to Kafka at `localhost:9092`.

## Start Kafka

From the repository root, start the broker:

```powershell
docker compose -f docker\docker-compose.yml up -d
```

Wait until it reports healthy:

```powershell
docker compose -f docker\docker-compose.yml ps
```

The broker exposes port `9092` to the host and persists data in the `kafka-data` Docker volume. To stop Kafka while preserving its data:

```powershell
docker compose -f docker\docker-compose.yml down
```

To remove the persisted Kafka data as well, run `docker compose -f docker\docker-compose.yml down -v`.

## Run the application

In another terminal, from the repository root:

```powershell
.\mvnw.cmd spring-boot:run
```

The REST API listens on port `8080`. Kafka topics `test-topic-3`, `test-topic-4`, and `customer-topic` are declared in the application configuration and created when the application connects to the broker. The string endpoints also use `test-topic-1` and `test-topic-2`; create these first to use the intended partition counts:

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic test-topic-1 --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic test-topic-2 --partitions 1 --replication-factor 1
```

## Publish messages

- `GET /producer-app/publish/{message}` sends one string to `test-topic-2`.
- `GET /producer-app/publish/bulk/{message}` sends 10,000 strings to `test-topic-1`.
- `GET /producer-app/publish/bulk/given-partition/{message}` sends 100 strings to partition 2 of `test-topic-4`.
- `POST /producer-app/publish/customer` sends a JSON customer object to `customer-topic`.

For example:

```powershell
curl.exe http://localhost:8080/producer-app/publish/hello
curl.exe -X POST http://localhost:8080/producer-app/publish/customer -H "Content-Type: application/json" -d '{"id":"123","name":"Ada","email":"ada@example.com","phone":"555-0100"}'
```

The `Customer` payload supports `id`, `name`, `email`, and `phone` fields. Producer send results are logged by the application.
