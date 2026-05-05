package br.com.alura.Kafka;

import org.apache.kafka.clients.consumer.*;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class SimpleConsumer {
    
    public static void main(String[] args) {
        // Consumer configuration
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.deserializer", 
            "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", 
            "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("group.id", "test-group");
        props.put("auto.offset.reset", "earliest"); // start from beginning
        
        try (Consumer<String, String> consumer = 
                new KafkaConsumer<>(props)) {
            
            String topic = "test-topic";
            consumer.subscribe(Collections.singletonList(topic));
            
            System.out.println("Listening for messages on topic: " + topic);
            
            // Poll for messages
            while (true) {
                ConsumerRecords<String, String> records = 
                    consumer.poll(Duration.ofMillis(100));
                
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("Received message:\n" +
                        "  Topic: %s\n" +
                        "  Partition: %d\n" +
                        "  Offset: %d\n" +
                        "  Key: %s\n" +
                        "  Value: %s\n\n",
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        record.key(),
                        record.value());
                }
                
                // Commit offsets
                consumer.commitSync();
            }
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}