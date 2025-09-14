#!/usr/bin/env python3
"""
Kafka Python Example - Producer and Consumer
Requirements: pip install kafka-python
"""

from kafka import KafkaProducer, KafkaConsumer
import json
import time
import threading
from datetime import datetime

# Kafka configuration
KAFKA_SERVERS = ['localhost:9092', 'localhost:9093', 'localhost:9094']
TOPIC_NAME = 'python-demo-topic'

def create_producer():
    """Create Kafka producer with proper configuration"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        acks='all',  # Wait for all replicas
        retries=3,
        max_in_flight_requests_per_connection=1  # Ensure ordering
    )

def create_consumer():
    """Create Kafka consumer with proper configuration"""
    return KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_SERVERS,
        auto_offset_reset='earliest',
        group_id='python-demo-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        key_deserializer=lambda x: x.decode('utf-8') if x else None,
        enable_auto_commit=True,
        auto_commit_interval_ms=1000
    )

def producer_example():
    """Send messages to Kafka"""
    producer = create_producer()
    
    try:
        print("Starting producer...")
        
        for i in range(10):
            # Create message
            message = {
                'id': i,
                'message': f'Hello from Python producer! Message #{i}',
                'timestamp': datetime.now().isoformat(),
                'source': 'python-producer'
            }
            
            # Send message
            key = f'key-{i}'
            future = producer.send(TOPIC_NAME, key=key, value=message)
            
            # Wait for send to complete
            record_metadata = future.get(timeout=10)
            
            print(f"Sent message {i}: {message['message']}")
            print(f"  Topic: {record_metadata.topic}")
            print(f"  Partition: {record_metadata.partition}")
            print(f"  Offset: {record_metadata.offset}")
            print()
            
            time.sleep(2)
            
    except Exception as e:
        print(f"Error in producer: {e}")
    finally:
        producer.close()
        print("Producer closed")

def consumer_example():
    """Consume messages from Kafka"""
    consumer = create_consumer()
    
    try:
        print("Starting consumer (waiting for messages)...")
        print("Press Ctrl+C to stop\n")
        
        for message in consumer:
            print(f"Received message:")
            print(f"  Key: {message.key}")
            print(f"  Value: {message.value}")
            print(f"  Topic: {message.topic}")
            print(f"  Partition: {message.partition}")
            print(f"  Offset: {message.offset}")
            print(f"  Timestamp: {datetime.fromtimestamp(message.timestamp / 1000)}")
            print("-" * 50)
            
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    except Exception as e:
        print(f"Error in consumer: {e}")
    finally:
        consumer.close()
        print("Consumer closed")

def run_producer_and_consumer():
    """Run both producer and consumer in separate threads"""
    print("Kafka Python Demo")
    print("=" * 50)
    print(f"Topic: {TOPIC_NAME}")
    print(f"Servers: {KAFKA_SERVERS}")
    print("=" * 50)
    
    # Start consumer in background thread
    consumer_thread = threading.Thread(target=consumer_example, daemon=True)
    consumer_thread.start()
    
    # Wait a bit for consumer to initialize
    time.sleep(3)
    
    # Start producer
    producer_example()
    
    # Keep main thread alive to see consumer output
    try:
        print("\nWaiting for consumer to process messages...")
        print("Press Ctrl+C to exit")
        time.sleep(30)
    except KeyboardInterrupt:
        print("\nExiting...")

if __name__ == "__main__":
    run_producer_and_consumer()
