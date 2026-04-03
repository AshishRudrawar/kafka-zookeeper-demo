# Kafka: Practical Examples & Quick Reference

Quick reference guide with copy-paste examples for common Kafka tasks.

> **Note**: Producer now supports two modes:
> - **Demo Mode**: Automatically sends 3 sample messages (runs without terminal input)
> - **Interactive Mode**: Type messages from terminal (use `< /dev/tty` on macOS)

## Quick Start (5 Minutes)

```bash
# 1. Navigate to project
cd /Users/ashishrudrawar/workspace/Github/kafka-zookeeper-demo

# 2. Set Java path
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"

# 3. Start Docker services
docker compose up -d && sleep 10

# 4. Build project
./gradlew clean build

# 5. Start consumer (Terminal 1)
./gradlew runConsumer

# 6. Start producer (Terminal 2) - Demo Mode (easiest!)
./gradlew runProducer

# 7. You'll see 3 demo messages flow from producer to consumer ✓
```

---

## Example 1: Demo Mode (Automatic Messages)

**Fastest way to test**: Demo mode sends 3 sample messages automatically.

**Terminal 1**: Consumer
```bash
./gradlew runConsumer
```

**Terminal 2**: Producer (Demo Mode)
```bash
./gradlew runProducer
```

**Expected Output**:
```
Producer running in demo mode (no interactive input detected)
Sent to partition 0 offset 0
Sent to partition 0 offset 1
Sent to partition 0 offset 2
Producer demo finished. messages=3

# Consumer sees:
Received key=key-0 value=Demo message 1: Hello Kafka partition=0 offset=0
Received key=key-1 value=Demo message 2: Testing producer partition=0 offset=1
Received key=key-2 value=Demo message 3: All systems go! partition=0 offset=2
```

---

## Example 2: Interactive Mode (Type Your Messages)

**For interactive typing on macOS**:

**Terminal 1**: Consumer
```bash
./gradlew runConsumer
```

**Terminal 2**: Producer (Interactive Mode)
```bash
./gradlew runProducer < /dev/tty
```

Then type messages:
```
message> First message
Sent to partition 0 offset 0
message> Second message  
Sent to partition 0 offset 1
message> Third message
Sent to partition 0 offset 2
message> exit
Producer stopped. messages=3
```

**Terminal 1** receives all messages:
```
Received key=key-0 value=First message partition=0 offset=0
Received key=key-1 value=Second message partition=0 offset=1
Received key=key-2 value=Third message partition=0 offset=2
```

---

## Example 2: Message Key Distribution

**Goal**: Show how keys determine partition assignment.

**Modify Producer.java** line ~32:
```java
// Change from:
ProducerRecord<String, String> record = 
    new ProducerRecord<>("demo-topic", "key-" + count, text);

// To send same key repeatedly:
ProducerRecord<String, String> record = 
    new ProducerRecord<>("demo-topic", "user-123", text);
```

Then:
```bash
./gradlew runProducer
# Type multiple messages - all go to SAME partition
# because same key = same partition (hash based)
```

**Why it matters**:
- Same user's messages always in same partition
- Preserves order per user/entity
- Enables stateful processing

---

## Example 3: Consumer Group Dynamics

**Scenario**: Multiple consumers, one topic, one partition

**Terminal 1**: Consumer 1
```bash
./gradlew runConsumer
# Name: Consumer 1
```

**Terminal 2**: Consumer 2
```bash
./gradlew runConsumer
# Name: Consumer 2
```

**Terminal 3**: Producer
```bash
./gradlew runProducer
message> Message 1
message> Message 2
message> Message 3
message> exit
```

**Observation**:
- Only Consumer 1 gets messages (it claimed the partition)
- Consumer 2 is idle (no partitions to consume)

**Check group status**:
```bash
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group demo-group \
  --describe

# Output:
# TOPIC       PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG CONSUMER-ID
# demo-topic  0         3              3              0   consumer-0
```

---

## Example 4: Rebalancing (Multiple Partitions)

**Create new topic with 2 partitions**:
```bash
docker exec kafka kafka-topics \
  --create \
  --topic multi-partition-demo \
  --partitions 2 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

**Modify Consumer.java** line ~22:
```java
// Change from:
consumer.subscribe(Collections.singletonList("demo-topic"));

// To:
consumer.subscribe(Collections.singletonList("multi-partition-demo"));
```

Rebuild:
```bash
./gradlew clean build
```

**Terminal 1**: Consumer 1
```bash
./gradlew runConsumer
```

**Terminal 2**: Consumer 2
```bash
./gradlew runConsumer
```

Both will log (rebalancing happened):
- Watch lag values in:
```bash
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group demo-group \
  --describe
```

**Output**:
```
TOPIC                    PARTITION CURRENT-OFFSET LAG CONSUMER-ID
multi-partition-demo     0         0              0   consumer-0
multi-partition-demo     1         0              0   consumer-1
```

Each consumer gets 1 partition!

---

## Example 5: Replaying Old Messages

**Scenario**: Consumer restarts and wants to re-read from beginning.

**Terminal 1**: Start consumer
```bash
./gradlew runConsumer
# Reads all messages
```

**Stop it** (Ctrl+C)

**Reset consumer group offset**:
```bash
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group demo-group \
  --topic demo-topic \
  --reset-offsets \
  --to-earliest \
  --execute
```

**Start consumer again**:
```bash
./gradlew runConsumer
# Receives all messages AGAIN!
# This proves messages are persisted
```

---

## Example 6: Message Durability Test

**Goal**: Prove messages survive broker restart.

**Terminal 1**: Start consumer
```bash
./gradlew runConsumer
# Don't type anything yet
```

**Terminal 2**: Send messages
```bash
./gradlew runProducer
message> Message before restart
message> exit
```

**Consumer sees it**:
```
Received key=key-0 value=Message before restart partition=0 offset=0
```

**Restart Kafka broker**:
```bash
docker compose restart kafka
sleep 5
```

**Terminal 2 again**: Send more messages
```bash
./gradlew runProducer
message> Message after restart
message> exit
```

**Consumer sees both** (proves persistence!):
```
Received key=key-0 value=Message before restart partition=0 offset=0
Received key=key-1 value=Message after restart partition=0 offset=1
```

---

## Example 7: High Throughput Test

**Goal**: Send many messages rapidly.

**Modify Producer.java** to send messages automatically:

```java
// Replace Scanner loop with:
System.out.println("Sending 100 messages...");
for (int i = 0; i < 100; i++) {
    ProducerRecord<String, String> record = 
        new ProducerRecord<>("demo-topic", "key-" + i, "Message " + i);
    try {
        RecordMetadata metadata = producer.send(record).get();
        if (i % 10 == 0) {
            System.out.println("Sent " + (i+1) + " messages...");
        }
    } catch (ExecutionException | InterruptedException e) {
        e.printStackTrace();
    }
}
System.out.println("Done!");
```

Then:
```bash
./gradlew runProducer
# Output:
# Sending 100 messages...
# Sent 1 messages...
# Sent 11 messages...
# Sent 21 messages...
# ... (should complete in <1 second)
# Done!
```

**Consumer** processes them all:
```
Received key=key-0 value=Message 0 ...
Received key=key-1 value=Message 1 ...
... (all 100 come through)
```

---

## Example 8: Error Scenarios

### Scenario A: Broker Down

**Terminal 1**: Consumer running
```bash
./gradlew runConsumer
# Working fine
```

**Stop broker**:
```bash
docker compose stop kafka
```

**Consumer output**:
```
Connection refused
...
(keeps retrying, doesn't crash)
```

**Restart broker**:
```bash
docker compose start kafka
```

**Consumer recovers**! (no data loss)

### Scenario B: Producer with Slow Network

**Modify Producer.java** to test timeout:

```java
props.put("request.timeout.ms", 1000);  // 1 second timeout
props.put("retries", 3);
```

Send 1000 byte message:
- If network slow, producer retries 3 times
- Fails after 3 retries

---

## Example 9: Monitoring Commands

### View Topics
```bash
docker exec kafka kafka-topics \
  --list \
  --bootstrap-server localhost:9092

# Output:
# __consumer_offsets
# demo-topic
```

### Topic Details
```bash
docker exec kafka kafka-topics \
  --describe \
  --topic demo-topic \
  --bootstrap-server localhost:9092

# Output:
# Topic: demo-topic
# PartitionCount: 1        ReplicationFactor: 1  Leader: 1
#
# Topic: demo-topic
# Partition: 0    Leader: 1    Replicas: [1]    Isr: [1]
```

### Consumer Group Lag
```bash
docker exec kafka kafka-consumer-groups \
  --describe \
  --group demo-group \
  --bootstrap-server localhost:9092

# Output:
# TOPIC       PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG CONSUMER-ID
# demo-topic  0         5              5              0   consumer-0
```

**LAG = 0** means caught up. **LAG > 0** means behind.

### Real-time Monitoring Loop
```bash
watch -n 1 'docker exec kafka kafka-consumer-groups \
  --describe \
  --group demo-group \
  --bootstrap-server localhost:9092'

# Updates every 1 second
# Press Ctrl+C to exit
```

---

## Example 10: Debug Mode

**Enable debug logging in Consumer.java**:

Add at top:
```java
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

private static final Logger logger = LoggerFactory.getLogger(Consumer.class);
```

Then in consumer loop:
```java
for (ConsumerRecord<String, String> record : records) {
    logger.info("Received: offset={}, key={}, value={}", 
        record.offset(), record.key(), record.value());
    System.out.printf("Received key=%s value=%s partition=%d offset=%d\n",
        record.key(), record.value(), record.partition(), record.offset());
}
```

---

## Cleanup Commands

### Stop All Services
```bash
docker compose down
```

### Stop & Remove Volumes (DELETES DATA)
```bash
docker compose down -v
```

### Clean Gradle Cache
```bash
./gradlew clean
```

### Clean Docker System
```bash
docker system prune
```

---

## Performance Tips

1. **Batch messages**: Send multiple messages before committing offset
2. **Increase partitions**: For parallel processing
3. **Consumer fetching**: Adjust `fetch.min.bytes` and `fetch.max.wait.ms`
4. **Compression**: `compression.type=snappy` for network efficiency
5. **Batch size**: Producer `batch.size` controls message batching

Example tuning:
```java
props.put("batch.size", 16384);           // 16 KB batches
props.put("linger.ms", 10);               // Wait 10ms for batch
props.put("compression.type", "snappy");  // Compress
props.put("acks", "1");                   // Fast (less durability)
```

---

## Common Mistakes

1. ❌ **Not waiting for message acknowledgment**
   ```java
   producer.send(record);  // WRONG - no "get()"
   // Message might not be sent yet!
   ```
   
   ✅ **Do this**:
   ```java
   producer.send(record).get();  // Wait for broker ack
   ```

2. ❌ **Reusing same consumer for different topics**
   ```java
   consumer.subscribe(Arrays.asList("topic1", "topic2", "topic1"));
   // WRONG - topic1 subscribed twice
   ```

3. ❌ **Not handling InterruptedException**
   ```java
   Thread.sleep(100);  // Can throw InterruptedException!
   ```

---

## Next: Custom Scenarios

Create your own test:
1. Modify topics in `docker-compose.yml`
2. Update consumer/producer group IDs
3. Add custom serialization (JSON, Protobuf)
4. Implement error handling & retries
5. Add metrics & monitoring

