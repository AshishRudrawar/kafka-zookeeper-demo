# Kafka + Zookeeper Setup

## 1) Install Docker

- macOS: https://www.docker.com/get-started

## 2) Start services

```bash
docker compose up -d
```

Verify:

```bash
docker logs zookeeper
docker logs kafka
```

## 3) Build project

```bash
./gradlew clean build
```

## 4) Run producer and consumer

```bash
./gradlew runConsumer
# in another shell:
./gradlew runProducer
```

## 5) Stop

```bash
docker compose down
```
