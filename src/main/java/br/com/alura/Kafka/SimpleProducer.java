package br.com.alura.Kafka;

import org.apache.kafka.clients.producer.*;
import java.util.Properties;

public class SimpleProducer {

    public static void main(String[] args) {
        // Producer configuration
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", 
            "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", 
            "org.apache.kafka.common.serialization.StringSerializer");
        props.put("acks", "all");
        
        try (Producer<String, String> producer = 
                new KafkaProducer<>(props)) {
            
            String topic = "test-topic";
            
            // Create 10 messages
            for (int i = 0; i < 10; i++) {
                String key = "key-" + i;
                String value = "Hello Kafka! - Message #" + i;
                
                ProducerRecord<String, String> record = 
                    new ProducerRecord<>(topic, key, value);
                
                // Send message asynchronously
                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        System.out.printf("Sent successfully! Topic: %s, " +
                            "Partition: %d, Offset: %d%n",
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset());
                    } else {
                        exception.printStackTrace();
                    }
                });
                
                // Small delay between messages
                Thread.sleep(500);
            }
            
            producer.flush();
            System.out.println("Messages sent successfully!");
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
