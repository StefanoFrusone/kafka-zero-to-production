# 🚀 Kafka Cluster with ZooKeeper - Docker Compose Setup

[![Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![ZooKeeper](https://img.shields.io/badge/Apache%20ZooKeeper-FF6B35?style=for-the-badge&logo=apache&logoColor=white)](https://zookeeper.apache.org/)

> **A production-ready Kafka cluster setup with ZooKeeper using Docker Compose, optimized for multi-language client connections.**

## 📋 Table of Contents

- [🎯 Overview](#🎯-overview)
- [📦 Prerequisites](#📦-prerequisites)
- [🚀 Quick Start](#🚀-quick-start)
- [📁 Project Structure](#📁-project-structure)
- [⚙️ Configuration](#️⚙️-configuration)
- [🔌 Connection Details](#🔌-connection-details)
- [💻 Language Examples](#💻-language-examples)
- [🛠️ Management Commands](#️🛠️-management-commands)
- [📊 Monitoring](#📊-monitoring)
- [❌ Troubleshooting](#❌-troubleshooting)
- [🔧 Advanced Configuration](#🔧-advanced-configuration)

## 🎯 Overview

This setup provides:
- **3-broker Kafka cluster** for high availability
- **ZooKeeper** for cluster coordination
- **External port exposure** for multi-language clients
- **Persistent data volumes** 
- **JMX monitoring** capabilities
- **Auto-topic creation** enabled

### Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Kafka Broker  │    │   Kafka Broker  │    │   Kafka Broker  │
│        1        │    │        2        │    │        3        │
│   Port: 9092    │    │   Port: 9093    │    │   Port: 9094    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
          │                       │                       │
          └───────────────────────┼───────────────────────┘
                                  │
                    ┌─────────────────┐
                    │   ZooKeeper     │
                    │   Port: 2181    │
                    └─────────────────┘
```

## 📦 Prerequisites

- 🐳 **Docker** (version 20.0+)
- 🔧 **Docker Compose** (version 2.0+)
- 💾 **At least 4GB RAM** available
- 🌐 **Ports 2181, 9092-9094, 9101-9103** available

### Quick Prerequisites Check

```bash
# Check Docker version
docker --version

# Check Docker Compose version
docker-compose --version

# Check available ports
netstat -tuln | grep -E ':(2181|909[2-4]|910[1-3])'
```

## 🚀 Quick Start

### 1. Create Project Directory

```bash
mkdir kafka-cluster && cd kafka-cluster
```

### 2. Create Docker Compose File

Create `docker-compose.yml`:

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    hostname: zookeeper
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    volumes:
      - zookeeper-data:/var/lib/zookeeper/data
      - zookeeper-logs:/var/lib/zookeeper/log
    networks:
      - kafka-network

  kafka-broker-1:
    image: confluentinc/cp-kafka:7.4.0
    hostname: kafka-broker-1
    container_name: kafka-broker-1
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "9101:9101"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-1:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_JMX_PORT: 9101
      KAFKA_JMX_HOSTNAME: localhost
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
    volumes:
      - kafka-1-data:/var/lib/kafka/data
    networks:
      - kafka-network
    healthcheck:
      test: ["CMD", "kafka-broker-api-versions", "--bootstrap-server", "localhost:9092"]
      interval: 30s
      timeout: 10s
      retries: 3

  kafka-broker-2:
    image: confluentinc/cp-kafka:7.4.0
    hostname: kafka-broker-2
    container_name: kafka-broker-2
    depends_on:
      - zookeeper
    ports:
      - "9093:9093"
      - "9102:9102"
    environment:
      KAFKA_BROKER_ID: 2
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-2:29093,PLAINTEXT_HOST://localhost:9093
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29093,PLAINTEXT_HOST://0.0.0.0:9093
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_JMX_PORT: 9102
      KAFKA_JMX_HOSTNAME: localhost
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
    volumes:
      - kafka-2-data:/var/lib/kafka/data
    networks:
      - kafka-network
    healthcheck:
      test: ["CMD", "kafka-broker-api-versions", "--bootstrap-server", "localhost:9093"]
      interval: 30s
      timeout: 10s
      retries: 3

  kafka-broker-3:
    image: confluentinc/cp-kafka:7.4.0
    hostname: kafka-broker-3
    container_name: kafka-broker-3
    depends_on:
      - zookeeper
    ports:
      - "9094:9094"
      - "9103:9103"
    environment:
      KAFKA_BROKER_ID: 3
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-3:29094,PLAINTEXT_HOST://localhost:9094
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29094,PLAINTEXT_HOST://0.0.0.0:9094
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_JMX_PORT: 9103
      KAFKA_JMX_HOSTNAME: localhost
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
    volumes:
      - kafka-3-data:/var/lib/kafka/data
    networks:
      - kafka-network
    healthcheck:
      test: ["CMD", "kafka-broker-api-versions", "--bootstrap-server", "localhost:9094"]
      interval: 30s
      timeout: 10s
      retries: 3

networks:
  kafka-network:
    driver: bridge

volumes:
  zookeeper-data:
    driver: local
  zookeeper-logs:
    driver: local
  kafka-1-data:
    driver: local
  kafka-2-data:
    driver: local
  kafka-3-data:
    driver: local
```

### 3. Start the Cluster

```bash
# Start all services in detached mode
docker-compose up -d

# Wait for services to be healthy (optional)
docker-compose ps
```

### 4. Verify Installation

```bash
# Check all containers are running
docker-compose ps

# Check cluster health
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --list
```

## 📁 Project Structure

```
kafka-cluster/
├── 📄 docker-compose.yml     # Main configuration file
├── 📄 README.md             # This file
├── 📂 examples/             # Example clients (optional)
│   ├── 🐍 python/
│   ├── ☕ java/
│   ├── 🟢 nodejs/
│   └── 🔷 golang/
└── 📂 scripts/              # Utility scripts (optional)
    ├── 🔧 create-topics.sh
    └── 🧹 cleanup.sh
```

## ⚙️ Configuration

### Port Mapping

| Service | Internal Port | External Port | Purpose |
|---------|---------------|---------------|---------|
| ZooKeeper | 2181 | 2181 | Client connections |
| Kafka Broker 1 | 29092/9092 | 9092 | Client connections |
| Kafka Broker 2 | 29093/9093 | 9093 | Client connections |
| Kafka Broker 3 | 29094/9094 | 9094 | Client connections |
| JMX Broker 1 | 9101 | 9101 | Monitoring |
| JMX Broker 2 | 9102 | 9102 | Monitoring |
| JMX Broker 3 | 9103 | 9103 | Monitoring |

### Key Configuration Parameters

- **Replication Factor**: `3` (high availability)
- **Min In-Sync Replicas**: `2` (data consistency)
- **Default Partitions**: `3` (parallelism)
- **Auto Topic Creation**: `Enabled`

## 🔌 Connection Details

### Bootstrap Servers for External Clients

```
localhost:9092,localhost:9093,localhost:9094
```

### Connection String Examples

```bash
# For Kafka CLI tools
--bootstrap-server localhost:9092,localhost:9093,localhost:9094

# For application properties
bootstrap.servers=localhost:9092,localhost:9093,localhost:9094

# For URLs
kafka://localhost:9092,localhost:9093,localhost:9094
```

## 💻 Language Examples

### 🐍 Python (kafka-python)

```python
from kafka import KafkaProducer, KafkaConsumer
import json

# Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all',  # Wait for all replicas
    retries=3
)

# Send message
producer.send('my-topic', {'message': 'Hello Kafka!'})
producer.flush()

# Consumer
consumer = KafkaConsumer(
    'my-topic',
    bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094'],
    auto_offset_reset='earliest',
    group_id='my-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

for message in consumer:
    print(f"Received: {message.value}")
```

### ☕ Java (Apache Kafka Client)

```java
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.*;
import java.util.*;

// Producer Configuration
Properties producerProps = new Properties();
producerProps.put("bootstrap.servers", "localhost:9092,localhost:9093,localhost:9094");
producerProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
producerProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
producerProps.put("acks", "all");

KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);

// Send message
producer.send(new ProducerRecord<>("my-topic", "key", "Hello Kafka!"));
producer.close();

// Consumer Configuration
Properties consumerProps = new Properties();
consumerProps.put("bootstrap.servers", "localhost:9092,localhost:9093,localhost:9094");
consumerProps.put("group.id", "my-group");
consumerProps.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
consumerProps.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
consumer.subscribe(Arrays.asList("my-topic"));
```

### 🟢 Node.js (kafkajs)

```javascript
const { Kafka } = require('kafkajs');

const kafka = Kafka({
  clientId: 'my-app',
  brokers: ['localhost:9092', 'localhost:9093', 'localhost:9094']
});

// Producer
const producer = kafka.producer();
await producer.connect();
await producer.send({
  topic: 'my-topic',
  messages: [
    { key: 'key1', value: 'Hello Kafka!' }
  ]
});

// Consumer
const consumer = kafka.consumer({ groupId: 'my-group' });
await consumer.connect();
await consumer.subscribe({ topic: 'my-topic' });

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    console.log({
      topic,
      partition,
      offset: message.offset,
      value: message.value.toString(),
    });
  },
});
```

### 🔷 Go (sarama)

```go
package main

import (
    "github.com/Shopify/sarama"
    "log"
)

func main() {
    config := sarama.NewConfig()
    config.Producer.RequiredAcks = sarama.WaitForAll
    config.Producer.Retry.Max = 3
    
    brokers := []string{"localhost:9092", "localhost:9093", "localhost:9094"}
    
    // Producer
    producer, err := sarama.NewSyncProducer(brokers, config)
    if err != nil {
        log.Fatal(err)
    }
    defer producer.Close()
    
    msg := &sarama.ProducerMessage{
        Topic: "my-topic",
        Value: sarama.StringEncoder("Hello Kafka!"),
    }
    
    partition, offset, err := producer.SendMessage(msg)
    if err != nil {
        log.Fatal(err)
    }
    
    log.Printf("Message sent to partition %d at offset %d", partition, offset)
}
```

## 🛠️ Management Commands

### Cluster Management

```bash
# Start cluster
docker-compose up -d

# Stop cluster
docker-compose down

# Restart cluster
docker-compose restart

# View cluster status
docker-compose ps

# View logs
docker-compose logs -f kafka-broker-1
docker-compose logs -f zookeeper
```

### Topic Management

```bash
# Create topic
docker exec kafka-broker-1 kafka-topics \
  --create \
  --topic my-topic \
  --bootstrap-server localhost:9092 \
  --replication-factor 3 \
  --partitions 6

# List topics
docker exec kafka-broker-1 kafka-topics \
  --list \
  --bootstrap-server localhost:9092

# Describe topic
docker exec kafka-broker-1 kafka-topics \
  --describe \
  --topic my-topic \
  --bootstrap-server localhost:9092

# Delete topic
docker exec kafka-broker-1 kafka-topics \
  --delete \
  --topic my-topic \
  --bootstrap-server localhost:9092
```

### Consumer Group Management

```bash
# List consumer groups
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --list

# Describe consumer group
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group my-group \
  --describe

# Reset consumer group offset
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group my-group \
  --topic my-topic \
  --reset-offsets \
  --to-earliest \
  --execute
```

### Testing Commands

```bash
# Console Producer
docker exec -it kafka-broker-1 kafka-console-producer \
  --topic my-topic \
  --bootstrap-server localhost:9092

# Console Consumer
docker exec -it kafka-broker-2 kafka-console-consumer \
  --topic my-topic \
  --bootstrap-server localhost:9092 \
  --from-beginning

# Consumer with specific group
docker exec -it kafka-broker-3 kafka-console-consumer \
  --topic my-topic \
  --bootstrap-server localhost:9092 \
  --group test-group
```

## 📊 Monitoring

### Health Checks

```bash
# Check broker health
docker exec kafka-broker-1 kafka-broker-api-versions \
  --bootstrap-server localhost:9092

# Check cluster metadata
docker exec kafka-broker-1 kafka-metadata-shell \
  --snapshot /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log
```

### JMX Monitoring

Connect to JMX endpoints for monitoring:
- Broker 1: `localhost:9101`
- Broker 2: `localhost:9102`
- Broker 3: `localhost:9103`

Example JConsole connection:
```bash
jconsole localhost:9101
```

### Log Monitoring

```bash
# Real-time logs for all services
docker-compose logs -f

# Specific service logs
docker-compose logs -f kafka-broker-1

# Log tail with timestamp
docker-compose logs -f --tail=100 kafka-broker-1
```

## ❌ Troubleshooting

### Common Issues

#### 1. Port Already in Use
```bash
# Check what's using the port
lsof -i :9092

# Kill process using port
sudo kill -9 <PID>
```

#### 2. Insufficient Memory
```bash
# Check Docker memory limit
docker system info | grep Memory

# Increase Docker memory in Docker Desktop settings
```

#### 3. Connection Refused
```bash
# Verify containers are running
docker-compose ps

# Check network connectivity
docker exec kafka-broker-1 telnet zookeeper 2181
```

#### 4. Topic Creation Failed
```bash
# Check ZooKeeper connection
docker exec kafka-broker-1 kafka-topics \
  --bootstrap-server localhost:9092 \
  --list

# Verify cluster is ready
docker-compose logs kafka-broker-1 | grep "started"
```

### Log Analysis

```bash
# Check for errors in logs
docker-compose logs kafka-broker-1 | grep ERROR

# Check ZooKeeper connectivity
docker-compose logs kafka-broker-1 | grep zookeeper

# Monitor cluster startup
docker-compose logs -f | grep "started\|ready"
```

### Reset Everything

```bash
# Stop and remove everything including volumes
docker-compose down -v

# Remove all Kafka-related containers and images
docker container prune -f
docker image rm $(docker images "*kafka*" -q) -f
docker image rm $(docker images "*zookeeper*" -q) -f

# Start fresh
docker-compose up -d
```

## 🔧 Advanced Configuration

### Custom Network Setup

```yaml
# Add to docker-compose.yml
networks:
  kafka-network:
    driver: bridge
    ipam:
      driver: default
      config:
        - subnet: 172.20.0.0/16
```

### Security Configuration (SASL/SSL)

For production environments, consider adding:

```yaml
environment:
  KAFKA_SECURITY_INTER_BROKER_PROTOCOL: SASL_SSL
  KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL: PLAIN
  KAFKA_SSL_KEYSTORE_LOCATION: /var/ssl/private/kafka.server.keystore.jks
  KAFKA_SSL_KEYSTORE_PASSWORD: password
  KAFKA_SSL_TRUSTSTORE_LOCATION: /var/ssl/private/kafka.server.truststore.jks
  KAFKA_SSL_TRUSTSTORE_PASSWORD: password
```

### Performance Tuning

```yaml
environment:
  # Increase batch size for better throughput
  KAFKA_REPLICA_FETCH_MAX_BYTES: 1048576
  KAFKA_MESSAGE_MAX_BYTES: 1048576
  
  # Adjust flush settings
  KAFKA_LOG_FLUSH_INTERVAL_MESSAGES: 10000
  KAFKA_LOG_FLUSH_INTERVAL_MS: 1000
  
  # Memory settings
  KAFKA_HEAP_OPTS: "-Xmx1G -Xms1G"
```

### Multi-Zone Deployment

```yaml
# Add rack awareness
environment:
  KAFKA_BROKER_RACK: rack-1  # Different for each broker
  KAFKA_REPLICA_SELECTOR_CLASS: org.apache.kafka.common.replica.RackAwareReplicaSelector
```

---

## 📚 Additional Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Platform Documentation](https://docs.confluent.io/)
- [Docker Compose Documentation](https://docs.docker.com/compose/)
- [Kafka Client Libraries](https://cwiki.apache.org/confluence/display/KAFKA/Clients)

## 🤝 Contributing

Feel free to submit issues, fork the repository, and create pull requests for improvements.

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

**Happy Streaming! 🎉**