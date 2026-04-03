package com.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.Properties;
import java.util.Scanner;
import java.util.concurrent.ExecutionException;

public class Producer {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("acks", "all");
        props.put("retries", 3);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props);
             Scanner scanner = new Scanner(System.in)) {
            System.out.println("Producer started. Type messages (exit to quit):");

            int count = 0;
            while (true) {
                System.out.print("message> ");
                String text = scanner.nextLine();
                if ("exit".equalsIgnoreCase(text)) break;

                ProducerRecord<String, String> record = new ProducerRecord<>("demo-topic", "key-" + count, text);
                try {
                    RecordMetadata metadata = producer.send(record).get();
                    System.out.println("Sent to partition " + metadata.partition() + " offset " + metadata.offset());
                } catch (ExecutionException | InterruptedException e) {
                    System.err.println("send failed: " + e.getMessage());
                }
                count++;
            }

            System.out.println("Producer stopped. messages=" + count);
        }
    }
}
