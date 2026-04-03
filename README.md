# Kafka + Zookeeper Demo

Complete working example of Apache Kafka producer/consumer using Docker Compose for infrastructure and Java with Gradle for the application.

## Prerequisites

- Docker & Docker Compose
- Java 21+
- Gradle (included via wrapper)

## Quick Start

### 1) Start Services

```bash
docker compose up -d
```

Verify:
```bash
docker ps
```

### 2) Build

```bash
./gradlew build
```

### 3) Run Producer (open Terminal 1)

```bash
./gradlew runProducer
```

Type messages and press Enter. Type `exit` to quit.

### 4) Run Consumer (open Terminal 2)

```bash
./gradlew runConsumer
```

### 5) Stop Services

```bash
docker compose down
```

## Project Structure

```
kafka-zookeeper-demo/
├── build.gradle.kts          # Gradle configuration with Kafka client
├── docker-compose.yml        # Zookeeper + Kafka services
├── Makefile                  # Convenience commands
├── README.md                 # This file
├── src/main/java/com/example/kafka/
│   ├── Producer.java         # Sends messages to "demo-topic"
│   ├── Consumer.java         # Receives messages from "demo-topic"
│   └── KafkaDemo.java        # Demo entry point
└── docs/
    ├── KafkaSetup.md                      # Detailed setup guide
    ├── ProducerConsumerArchitecture.md    # Architecture overview
    ├── **CompleteGuide.md**               # ⭐ START HERE: Step-by-step tutorial
    └── **PracticalExamples.md**           # Copy-paste examples & scenarios
```

## 📚 Documentation

- **[CompleteGuide.md](docs/CompleteGuide.md)** ⭐ **START HERE**
  - Prerequisites & installation
  - Understanding Kafka concepts
  - Step-by-step setup
  - 5 real-world scenarios with examples
  - Troubleshooting guide

- **[PracticalExamples.md](docs/PracticalExamples.md)** - Quick reference
  - 5-minute quick start
  - Copy-paste command examples
  - 10 practical scenarios
  - Debug & monitoring commands
  - Performance tips

- [ProducerConsumerArchitecture.md](docs/ProducerConsumerArchitecture.md) - Architecture details
- [KafkaSetup.md](docs/KafkaSetup.md) - Setup reference

## Useful Commands

```bash
make docker-up              # Start Docker services
make docker-down            # Stop Docker services
make build                  # Build project
make run-producer           # Run producer
make run-consumer           # Run consumer
make test                   # Run tests
```

## Technology Stack

- **Apache Kafka**: 7.6.0 (Confluent Platform)
- **Zookeeper**: 7.6.0 (Confluent Platform)
- **Java**: 21
- **Gradle**: 9.4.1
- **Kafka Client**: 3.6.1

