# Kafka + Zookeeper Demo

This demo app shows a Kafka producer and consumer using local Docker-based Kafka + Zookeeper.

## Start services

```bash
docker compose up -d
```

## Build

```bash
./gradlew clean build
```

## Run

Producer:
```bash
./gradlew runProducer
```

Consumer:
```bash
./gradlew runConsumer
```

Demo info:
```bash
./gradlew runDemo
```

## Clean up

```bash
docker compose down
```
