package com.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.NoSuchElementException;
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

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            // Check if running in demo mode (no interactive input)
            boolean isDemoMode = System.console() == null;
            
            if (isDemoMode) {
                // Demo mode: send sample messages automatically
                System.out.println("Producer running in demo mode (no interactive input detected)");
                String[] demoMessages = {
                    "Demo message 1: Hello Kafka",
                    "Demo message 2: Testing producer",
                    "Demo message 3: All systems go!"
                };
                
                for (int i = 0; i < demoMessages.length; i++) {
                    sendMessage(producer, i, demoMessages[i]);
                }
                System.out.println("Producer demo finished. messages=" + demoMessages.length);
            } else {
                // Interactive mode: read from stdin
                try (Scanner scanner = new Scanner(System.in)) {
                    System.out.println("Producer started. Type messages (exit to quit):");

                    int count = 0;
                    while (true) {
                        System.out.print("message> ");
                        System.out.flush();

                        String text;
                        try {
                            if (!scanner.hasNextLine()) {
                                System.out.println("\nNo input available. Exiting.");
                                break;
                            }
                            text = scanner.nextLine();
                        } catch (NoSuchElementException e) {
                            System.out.println("\nInput stream closed. Exiting.");
                            break;
                        }

                        if ("exit".equalsIgnoreCase(text)) break;

                        sendMessage(producer, count, text);
                        count++;
                    }

                    System.out.println("Producer stopped. messages=" + count);
                }
            }
        }
    }

    private static void sendMessage(KafkaProducer<String, String> producer, int count, String text) {
        ProducerRecord<String, String> record = new ProducerRecord<>("demo-topic", "key-" + count, text);
        try {
            RecordMetadata metadata = producer.send(record).get();
            System.out.println("Sent to partition " + metadata.partition() + " offset " + metadata.offset());
        } catch (ExecutionException | InterruptedException e) {
            System.err.println("send failed: " + e.getMessage());
        }
    }
}
