# Kafka + Zookeeper: Complete Step-by-Step Guide

This guide walks through running Kafka locally with Docker, understanding core concepts, and exploring important real-world scenarios.

## Table of Contents
1. [Prerequisites & Installation](#prerequisites--installation)
2. [Understanding Kafka Concepts](#understanding-kafka-concepts)
3. [Step-by-Step Setup](#step-by-step-setup)
4. [Running Your First Producer/Consumer](#running-your-first-producerconsumer)
5. [Scenario 1: Basic Message Flow](#scenario-1-basic-message-flow)
6. [Scenario 2: Multiple Producers](#scenario-2-multiple-producers)
7. [Scenario 3: Consumer Groups](#scenario-3-consumer-groups)
8. [Scenario 4: Partitions & Load Balancing](#scenario-4-partitions--load-balancing)
9. [Scenario 5: Message Persistence & Replayability](#scenario-5-message-persistence--replayability)
10. [Troubleshooting](#troubleshooting)

---

## Prerequisites & Installation

### System Requirements
- **macOS** (M1/M2 or Intel)
- **Docker Desktop** (installed and running)
- **Java 21+** (via Homebrew: `brew install openjdk@21`)
- **Gradle** (included in project via wrapper)

### Verify Installations

```bash
# Check Docker
docker --version
# Expected: Docker version 26.0.0 or higher

# Check Java
/opt/homebrew/opt/openjdk@21/bin/java -version
# Expected: openjdk version "21.0.10"

# Check Gradle (will download on first use)
cd kafka-zookeeper-demo
./gradlew --version
# Expected: Gradle 9.4.1
```

---

## Understanding Kafka Concepts

### 1. **Broker**
A Kafka server that stores messages and serves producers/consumers.
- In our setup: Running in Docker container `kafka`
- Port: `9092` (for clients), `29092` (internal)

### 2. **Topic**
A named stream of messages. Think of it as a category or feed.
- Our demo uses: `demo-topic`
- Messages are organized by topic

### 3. **Producer**
An application that sends (publishes) messages to a topic.
- In our project: `Producer.java`
- Sends to: `localhost:9092`
- Serialization: String key/value

### 4. **Consumer**
An application that reads (subscribes to) messages from a topic.
- In our project: `Consumer.java`
- Connected to: `localhost:9092`
- Consumer Group: `demo-group`

### 5. **Partition**
A topic is divided into partitions for parallelism.
- Default: 1 partition (in our `docker-compose.yml`)
- Higher partitions = more parallelism
- Messages in same partition = ordered

### 6. **Zookeeper**
Manages Kafka cluster state (brokers, topics, partitions).
- In our setup: Running in Docker container `zookeeper`
- Port: `2181`
- Handles coordination and leader election

### 7. **Consumer Group**
Multiple consumers can join a group to process messages in parallel.
- Our demo group: `demo-group`
- Each partition assigned to one consumer in the group

---

## Step-by-Step Setup

### Step 1: Navigate to Project Directory

```bash
cd /Users/ashishrudrawar/workspace/Github/kafka-zookeeper-demo
```

### Step 2: Set Java Path (Mac M1/M2)

```bash
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"

# Verify
java -version
```

If on Intel Mac, use:
```bash
export PATH="/usr/libexec/java_home -v 21/bin:$PATH"
```

### Step 3: Start Docker Services

```bash
docker compose up -d
```

Expected output:
```
[+] up 2/2
 ✔ Container zookeeper Running
 ✔ Container kafka     Running
```

### Step 4: Verify Services Are Running

```bash
docker ps
```

Expected output:
```
CONTAINER ID   IMAGE                             STATUS
2a8777489c01   confluentinc/cp-kafka:7.6.0       Up 1 minute
646b9139e9ed   confluentinc/cp-zookeeper:7.6.0   Up 1 minute
```

### Step 5: Build the Project

```bash
./gradlew clean build
```

Expected final output:
```
BUILD SUCCESSFUL in 20s
6 actionable tasks: 5 executed, 1 up-to-date
```

---

## Running Your First Producer/Consumer

### Terminal 1: Start Consumer

```bash
# Terminal 1
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"
cd /Users/ashishrudrawar/workspace/Github/kafka-zookeeper-demo
./gradlew runConsumer
```

Expected output:
```
Consumer started. Polling messages...
```

The consumer will wait for messages.

### Terminal 2: Start Producer (Demo Mode)

```bash
# Terminal 2 (new terminal window)
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"
cd /Users/ashishrudrawar/workspace/Github/kafka-zookeeper-demo
./gradlew runProducer
```

Expected output (demo mode - sends sample messages automatically):
```
Producer running in demo mode (no interactive input detected)
Sent to partition 0 offset 0
Sent to partition 0 offset 1
Sent to partition 0 offset 2
Producer demo finished. messages=3
```

### Terminal 2: Start Producer (Interactive Mode)

To send messages interactively from your terminal:

```bash
# Terminal 2
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"
cd /Users/ashishrudrawar/workspace/Github/kafka-zookeeper-demo

# This opens the producer in interactive mode
./gradlew runProducer < /dev/tty
```

Expected output:
```
Producer started. Type messages (exit to quit):
message> Hello from Kafka!
Sent to partition 0 offset 0
message> This is message 2
Sent to partition 0 offset 1
message> Kafka rocks!
Sent to partition 0 offset 2
message> exit
Producer stopped. messages=3
```

### See Consumer Receive

Terminal 1 shows:
```
Consumer started. Polling messages...
Received key=key-0 value=Hello from Kafka! partition=0 offset=0
Received key=key-1 value=This is message 2 partition=0 offset=1
Received key=key-2 value=Kafka rocks! partition=0 offset=2
```

---

## Scenario 1: Basic Message Flow

### Objective
Understand how a single message flows from producer to consumer.

### What Happens

1. **Producer sends message**:
   - Creates `ProducerRecord` with key and value
   - Sends to broker at `localhost:9092`
   - Broker stores in `demo-topic` partition 0
   - Returns metadata (partition, offset)

2. **Broker persists message**:
   - Writes to disk (durability)
   - Replicates if configured (we have 1 replica)
   - Acknowledges with `acks=all`

3. **Consumer polls broker**:
   - Every 1 second: `consumer.poll(Duration.ofSeconds(1))`
   - Fetches new messages from offset it last read
   - First run: `auto.offset.reset=earliest` → starts from beginning
   - Processes and prints each message

### Code Flow

**Producer side** (simplified):
```java
ProducerRecord<String, String> record = 
    new ProducerRecord<>("demo-topic", "key-1", "Hello!");
RecordMetadata metadata = producer.send(record).get();
// metadata.partition() = 0
// metadata.offset() = 5
```

**Consumer side** (simplified):
```java
consumer.subscribe(Collections.singletonList("demo-topic"));
ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
for (ConsumerRecord<String, String> record : records) {
    // record.key() = "key-1"
    // record.value() = "Hello!"
    // record.offset() = 5
}
```

---

## Scenario 2: Multiple Producers

### Objective
Understand how multiple producers write to the same topic.

### Setup

Terminal 1: Consumer (same as before)
```bash
./gradlew runConsumer
```

Terminal 2: Producer 1
```bash
./gradlew runProducer
# Type: "Message from Producer 1"
```

Terminal 3: Producer 2
```bash
./gradlew runProducer
# Type: "Message from Producer 2"
```

### What Happens

Both producers send to same topic `demo-topic`. Messages are interleaved:

**Producer 1 → Broker**:
```
Send: "Message from Producer 1"
→ Stored at offset 0
```

**Producer 2 → Broker** (concurrent):
```
Send: "Message from Producer 2"  
→ Stored at offset 1
```

**Consumer sees both** (in order):
```
Received key=key-0 value=Message from Producer 1 offset=0
Received key=key-1 value=Message from Producer 2 offset=1
```

### Key Insight
- Multiple producers can write to same topic
- Broker handles ordering per partition
- All messages stored durably
- Consumer sees all messages in order (per partition)

---

## Scenario 3: Consumer Groups

### Objective
Understand how multiple consumers share the work using consumer groups.

### Setup

First, we need to modify the code to run multiple consumers. For this scenario, we'll use Docker to create multiple consumer instances.

**Option A: Manual Testing with Same Group**

1. Start **Consumer 1** in new terminal:
```bash
./gradlew runConsumer
```

2. Start **Consumer 2** in another terminal (same code, different process):
```bash
./gradlew runConsumer
```

Both connect to group `demo-group`. Only one gets messages at a time because we have 1 partition.

3. Start **Producer**:
```bash
./gradlew runProducer
```

Send 3 messages:
```
message> Message 1
message> Message 2
message> Message 3
```

### What Happens

With 1 partition:
- **Consumer 1** gets assigned the partition
- **Consumer 2** remains idle (no partitions assigned)
- Only Consumer 1 receives messages

**Consumer 1 output**:
```
Received key=key-0 value=Message 1 partition=0 offset=0
Received key=key-1 value=Message 2 partition=0 offset=1
Received key=key-2 value=Message 3 partition=0 offset=2
```

**Consumer 2 output**:
```
Consumer started. Polling messages...
(waiting... no messages because no partition assigned)
```

### With Multiple Partitions

To see load balancing, modify `docker-compose.yml`:

```yaml
KAFKA_NUM_PARTITIONS: 3
```

Then:
- Partition 0 → Consumer 1
- Partition 1 → Consumer 2
- Partition 2 → Consumer 1 (if only 2 consumers)

Now both consumers receive messages concurrently!

### Key Insight
- Consumer group = shared workload
- One partition per consumer max
- More partitions = better parallelism
- Rebalancing happens when consumer joins/leaves

---

## Scenario 4: Partitions & Load Balancing

### Objective
Understand how partitions enable parallel processing.

### Architecture

Single partition (default):
```
Producer 1 ──┐
Producer 2 ──┼──→ Topic "demo-topic" ──→ [Partition 0] ──→ Consumer
Producer 3 ──┘
```

Multiple partitions (3):
```
Producer 1 ──┐        ┌──→ [Partition 0] ──→ Consumer 1
Producer 2 ──┼──→ Topic ──→ [Partition 1] ──→ Consumer 2
Producer 3 ──┘        └──→ [Partition 2] ──→ Consumer 3
```

### How Producer Chooses Partition

**By key** (default):
```java
ProducerRecord<String, String> record = 
    new ProducerRecord<>("demo-topic", "user-123", "message");
// Hash("user-123") % 3 = partition (e.g., 1)
```

**Same key always goes to same partition** (ordering guarantee per key!)

By round-robin (null key):
```java
ProducerRecord<String, String> record = 
    new ProducerRecord<>("demo-topic", null, "message");
// Cycles through partitions
```

### Testing

Modify `Producer.java` to send to 3 partitions:

1. Create topic with 3 partitions:
```bash
docker exec kafka kafka-topics \
  --create \
  --topic demo-topic-3part \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

2. Run 3 consumers (each gets 1 partition)

3. Run producer sendingto new topic

Messages automatically distributed!

### Key Insight
- Partitions enable parallel processing
- Key determines partition (same key = same partition)
- Order guaranteed per partition, not globally
- Scale by adding more partitions

---

## Scenario 5: Message Persistence & Replayability

### Objective
Understand how Kafka stores messages and allows replaying.

### Current Behavior

1. Start **Consumer**:
```bash
./gradlew runConsumer
```
It says `auto.offset.reset=earliest` → reads from start.

2. It will receive ALL messages (from offset 0).

3. Stop Consumer (Ctrl+C).

4. Start **Producer**:
```bash
./gradlew runProducer
```
Send new messages.

5. Start **Consumer** again:
```bash
./gradlew runConsumer
```

### What You See

**Consumer sees**:
```
(all old messages from offset 0)
Received key=key-0 value=Message 1 partition=0 offset=0
Received key=key-1 value=Message 2 partition=0 offset=1
Received key=key-2 value=Message 3 partition=0 offset=2
Received key=key-3 value=Hello partition=0 offset=3  (new message)
```

### Key Insight: Offset Management

Consumer commits offset after reading:
```java
props.put("enable.auto.commit", "true");  // auto-commit every 5s
```

1. Consumer reads messages up to offset 100
2. Commits offset 101
3. On restart, starts from 101 (next unread)
4. With `earliest`: restarts from 0

### Replaying Messages

To replay from middle:
```bash
# Modify Consumer.java to start from specific offset
consumer.seek(new TopicPartition("demo-topic", 0), 50);
// Now reads from offset 50 forward
```

### Retention

Messages stored for:
```
Default: 7 days
Configurable per topic or broker
```

Old messages automatically deleted after retention period.

### Key Insight
- Messages durable on disk
- Consumers track position (offset)
- Can replay by resetting offset
- Enables event sourcing patterns

---

## Troubleshooting

### Issue 1: "Connection refused" when running producer/consumer

**Symptom**:
```
[WARN] Connection to localhost:9092 could not be established
```

**Solution**:
```bash
# Check if Docker services running
docker ps

# If not running:
docker compose up -d

# Wait 10 seconds for Kafka startup
sleep 10
```

### Issue 2: Consumer not receiving messages

**Symptom**:
```
Consumer started. Polling messages...
(no output, stuck waiting)
```

**Solution**:
1. **Check producer sent messages**:
```bash
docker exec kafka kafka-console-consumer \
  --topic demo-topic \
  --from-beginning \
  --bootstrap-server localhost:9092 \
  --max-messages 5
```

2. **Check consumer group offset**:
```bash
docker exec kafka kafka-consumer-groups \
  --group demo-group \
  --describe \
  --bootstrap-server localhost:9092
```

3. **Reset consumer group offset** (restart from beginning):
```bash
docker exec kafka kafka-consumer-groups \
  --group demo-group \
  --reset-offsets \
  --to-earliest \
  --execute \
  --topic demo-topic \
  --bootstrap-server localhost:9092
```

### Issue 3: Producer send times out

**Symptom**:
```
send failed: Broker not reachable
```

**Solution**:
```bash
# Verify Kafka broker is healthy
docker logs kafka | tail -20

# Check if bootstrap server reachable
telnet localhost 9092

# Restart Kafka
docker compose restart kafka
sleep 5
```

### Issue 4: "Unable to locate a Java Runtime"

**Symptom**:
```
The operation couldn't be completed. Unable to locate a Java Runtime.
```

**Solution**:
```bash
# Set Java path explicitly
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"

# Verify
which java
java -version
```

---

## Useful Docker Commands

### View Kafka Logs
```bash
docker logs kafka -f        # Follow logs
docker logs kafka --tail 20 # Last 20 lines
```

### List Topics
```bash
docker exec kafka kafka-topics \
  --list \
  --bootstrap-server localhost:9092
```

### Describe Topic
```bash
docker exec kafka kafka-topics \
  --describe \
  --topic demo-topic \
  --bootstrap-server localhost:9092
```

### List Consumer Groups
```bash
docker exec kafka kafka-consumer-groups \
  --list \
  --bootstrap-server localhost:9092
```

### View Consumer Group Details
```bash
docker exec kafka kafka-consumer-groups \
  --group demo-group \
  --describe \
  --bootstrap-server localhost:9092
```

### Clean Up
```bash
docker compose down              # Stop all services
docker compose down -v           # Stop and remove volumes
docker system prune              # Clean up unused containers/images
```

---

## Summary

| Concept | What It Does |
|---------|-------------|
| **Broker** | Stores messages, serves clients |
| **Topic** | Named message stream |
| **Partition** | Enables parallelism, ordered per partition |
| **Producer** | Sends messages |
| **Consumer** | Reads messages, tracks offset |
| **Consumer Group** | Multiple consumers share workload |
| **Offset** | Message position, enables replaying |
| **Zookeeper** | Coordinates brokers, manages cluster state |

## Next Steps

1. **Run all scenarios** to understand Kafka
2. **Modify code** to create multiple partitions
3. **Add error handling** to production code
4. **Explore monitoring** (Kafka metrics, JMX)
5. **Deploy to cloud** (AWS MSK, Confluent Cloud, etc.)

