#!/bin/bash

# Kafka Routing Demo: 2 Consumers + 1 Producer
# Shows how messages are distributed across partitions

set -e

export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"
BOOTSTRAP="localhost:9092"
TOPIC="routing-demo"
GROUP="routing-group"

echo "============================================"
echo "KAFKA ROUTING DEMO"
echo "============================================"
echo ""

# Step 1: Create topic
echo "📌 Step 1: Creating 2-partition topic..."
docker exec kafka kafka-topics \
  --create \
  --topic "$TOPIC" \
  --partitions 2 \
  --replication-factor 1 \
  --bootstrap-server "$BOOTSTRAP" \
  --if-not-exists 2>/dev/null || true

sleep 2

# Verify
echo "✓ Topic created. Details:"
docker exec kafka kafka-topics \
  --describe \
  --topic "$TOPIC" \
  --bootstrap-server "$BOOTSTRAP" | grep -E "Partition|Leader"

echo ""
echo "============================================"
echo "To run the demo, open 3 terminals:"
echo "============================================"
echo ""

echo "📺 Terminal 1: MONITOR (Partition Assignments)"
echo "================================================"
cat << 'CMD1'
# Paste this to see real-time partition assignments:
watch -n 2 'docker exec kafka kafka-consumer-groups --group routing-group --describe --bootstrap-server localhost:9092 2>/dev/null | tail -5 || echo "Waiting for consumers to join..."'
CMD1
echo ""

echo "👥 Terminal 2: CONSUMER 1"
echo "=========================="
cat << 'CMD2'
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"
cd /Users/ashishrudrawar/workspace/Github/kafka-zookeeper-demo

# Create consumer running on routing-demo topic
cat > Consumer1.java << 'JAVA'
package com.example.kafka;
import org.apache.kafka.clients.consumer.*;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class Consumer1 {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "routing-group");
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("auto.offset.reset", "earliest");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("routing-demo"));
            System.out.println("🔷 CONSUMER 1 STARTED - Waiting for messages...");

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("🔷 CONSUMER 1: Got message from PARTITION %d (offset %d): %s\n",
                            record.partition(), record.offset(), record.value());
                }
            }
        }
    }
}
JAVA

javac -cp build/classes/java/main:$(find ~/.gradle -path "*/kafka-clients-3.6.1.jar" | head -1) Consumer1.java
java -cp .:build/classes/java/main:$(find ~/.gradle -path "*/kafka-clients-3.6.1.jar" | head -1) Consumer1
CMD2
echo ""

echo "👥 Terminal 3: CONSUMER 2"
echo "=========================="
cat << 'CMD3'
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"
cd /Users/ashishrudrawar/workspace/Github/kafka-zookeeper-demo

# Create consumer 2 (same code, will join same group)
cat > Consumer2.java << 'JAVA'
package com.example.kafka;
import org.apache.kafka.clients.consumer.*;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class Consumer2 {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "routing-group");
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("auto.offset.reset", "earliest");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("routing-demo"));
            System.out.println("🟦 CONSUMER 2 STARTED - Waiting for messages...");

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("🟦 CONSUMER 2: Got message from PARTITION %d (offset %d): %s\n",
                            record.partition(), record.offset(), record.value());
                }
            }
        }
    }
}
JAVA

javac -cp build/classes/java/main:$(find ~/.gradle -path "*/kafka-clients-3.6.1.jar" | head -1) Consumer2.java
java -cp .:build/classes/java/main:$(find ~/.gradle -path "*/kafka-clients-3.6.1.jar" | head -1) Consumer2
CMD3
echo ""

echo "📤 Terminal 4: PRODUCER"
echo "======================"
cat << 'CMD4'
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"
cd /Users/ashishrudrawar/workspace/Github/kafka-zookeeper-demo

# Create producer for routing-demo topic
cat > ProducerDemo.java << 'JAVA'
package com.example.kafka;
import org.apache.kafka.clients.producer.*;
import java.util.Properties;
import java.util.Scanner;

public class ProducerDemo {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props);
             Scanner scanner = new Scanner(System.in)) {
            
            System.out.println("📤 PRODUCER STARTED - Type messages (exit to quit):");
            int count = 0;

            while (true) {
                System.out.print("message> ");
                System.out.flush();
                String msg = scanner.nextLine().trim();
                
                if (msg.isEmpty()) continue;
                if ("exit".equalsIgnoreCase(msg)) break;

                ProducerRecord<String, String> record = 
                    new ProducerRecord<>("routing-demo", "key-" + count, msg);
                
                RecordMetadata metadata = producer.send(record).get();
                System.out.printf("✓ Sent to PARTITION %d (offset %d)\n", 
                    metadata.partition(), metadata.offset());
                count++;
            }
            System.out.println("Producer stopped. Total sent: " + count);
        }
        catch (Exception e) {
            e.printStackTrace();
        }
    }
}
JAVA

javac -cp build/classes/java/main:$(find ~/.gradle -path "*/kafka-clients-3.6.1.jar" | head -1) ProducerDemo.java
java -cp .:build/classes/java/main:$(find ~/.gradle -path "*/kafka-clients-3.6.1.jar" | head -1) ProducerDemo
CMD4

echo ""
echo "============================================"
echo "WHAT YOU'LL SEE:"
echo "============================================"
echo ""
echo "1. Monitor shows partition assignments:"
echo "   Partition 0 → Consumer 1"
echo "   Partition 1 → Consumer 2"
echo ""
echo "2. Messages are AUTOMATICALLY routed:"
echo "   Producer sends message ('key-0' → hashes to Partition 0)"
echo "   ↓"
echo "   Consumer 1 receives it (watching Partition 0)"
echo ""
echo "3. Each consumer only sees its assigned partition!"
echo "   This is LOAD BALANCING in action!"
echo ""
echo "============================================"
