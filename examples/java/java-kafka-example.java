import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Kafka Java Example - Producer and Consumer
 * 
 * Dependencies (Maven):
 * <dependency>
 *     <groupId>org.apache.kafka</groupId>
 *     <artifactId>kafka-clients</artifactId>
 *     <version>3.6.0</version>
 * </dependency>
 */
public class KafkaJavaExample {
    
    private static final String BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094";
    private static final String TOPIC_NAME = "java-demo-topic";
    private static final String CONSUMER_GROUP = "java-demo-group";
    
    public static void main(String[] args) {
        System.out.println("Kafka Java Demo");
        System.out.println("===============");
        System.out.println("Topic: " + TOPIC_NAME);
        System.out.println("Servers: " + BOOTSTRAP_SERVERS);
        System.out.println("===============\n");
        
        ExecutorService executor = Executors.newFixedThreadPool(2);
        
        // Start consumer in background
        executor.submit(KafkaJavaExample::runConsumer);
        
        // Wait a bit for consumer to initialize
        try {
            Thread.sleep(3000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        // Start producer
        executor.submit(KafkaJavaExample::runProducer);
        
        // Keep main thread alive
        try {
            Thread.sleep(30000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        executor.shutdown();
    }
    
    private static void runProducer() {
        Properties props = createProducerProperties();
        
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.println("Starting producer...\n");
            
            for (int i = 0; i < 10; i++) {
                String key = "key-" + i;
                String value = createMessage(i);
                
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC_NAME, key, value);
                
                try {
                    RecordMetadata metadata = producer.send(record).get();
                    
                    System.out.printf("Sent message %d:%n", i);
                    System.out.printf("  Key: %s%n", key);
                    System.out.printf("  Value: %s%n", value);
                    System.out.printf("  Topic: %s%n", metadata.topic());
                    System.out.printf("  Partition: %d%n", metadata.partition());
                    System.out.printf("  Offset: %d%n", metadata.offset());
                    System.out.println();
                    
                    Thread.sleep(2000);
                    
                } catch (Exception e) {
                    System.err.println("Error sending message " + i + ": " + e.getMessage());
                }
            }
            
        } catch (Exception e) {
            System.err.println("Producer error: " + e.getMessage());
        }
        
        System.out.println("Producer finished");
    }
    
    private static void runConsumer() {
        Properties props = createConsumerProperties();
        
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC_NAME));
            
            System.out.println("Starting consumer (waiting for messages)...");
            System.out.println("Press Ctrl+C to stop\n");
            
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, String> record : records) {
                    System.out.println("Received message:");
                    System.out.printf("  Key: %s%n", record.key());
                    System.out.printf("  Value: %s%n", record.value());
                    System.out.printf("  Topic: %s%n", record.topic());
                    System.out.printf("  Partition: %d%n", record.partition());
                    System.out.printf("  Offset: %d%n", record.offset());
                    System.out.printf("  Timestamp: %s%n", 
                        LocalDateTime.ofEpochSecond(record.timestamp() / 1000, 0, 
                        java.time.ZoneOffset.UTC).format(DateTimeFormatter.ISO_LOCAL_DATE_TIME));
                    System.out.println("-".repeat(50));
                }
            }
            
        } catch (Exception e) {
            System.err.println("Consumer error: " + e.getMessage());
        }
    }
    
    private static Properties createProducerProperties() {
        Properties props = new Properties();
        
        // Basic configuration
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Reliability settings
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        // Performance settings
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        
        return props;
    }
    
    private static Properties createConsumerProperties() {
        Properties props = new Properties();
        
        // Basic configuration
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, CONSUMER_GROUP);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        
        // Consumer behavior
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 1000);
        
        // Performance settings
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        
        return props;
    }
    
    private static String createMessage(int index) {
        return String.format(
            "{\"id\":%d,\"message\":\"Hello from Java producer! Message #%d\",\"timestamp\":\"%s\",\"source\":\"java-producer\"}",
            index,
            index,
            LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME)
        );
    }
}
