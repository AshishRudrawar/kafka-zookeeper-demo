# Kafka Producer/Consumer Architecture

## Producer
- Connects to `localhost:9092`
- Publishes to topic `demo-topic`
- Uses `StringSerializer` for keys and values
- Uses strong durability (`acks=all`)

## Consumer
- Connects to `localhost:9092`
- Joins group `demo-group`
- Uses `StringDeserializer` for keys and values
- Reads from start with `auto.offset.reset=earliest`

## Topic Flow
1. Producer sends message to `demo-topic`
2. Kafka broker stores message in partition
3. Consumer polls broker and prints message

## Docker Compose
- zookeeper at `localhost:2181`
- kafka at `localhost:9092`
- internal Kafka listener at `kafka:29092`

## Quick run
1. `docker compose up -d`
2. `./gradlew runConsumer`
3. `./gradlew runProducer`
