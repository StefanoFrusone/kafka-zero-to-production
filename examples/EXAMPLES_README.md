# Kafka Client Examples

Working examples of Kafka producers and consumers in multiple programming languages. All examples connect to the Docker Compose Kafka cluster and demonstrate basic message production and consumption.

## Prerequisites

### 1. System Requirements
- Docker 20.10+
- Docker Compose 1.27+
- Available ports: 9092, 9093, 9094

### 2. Kafka Cluster Setup

**Step 1**: Start the Kafka cluster
```bash
docker-compose up -d
```

**Step 2**: Verify all brokers are running
```bash
docker-compose ps
```

**Expected output**:
```
NAME                IMAGE               STATUS
kafka-broker-1      confluentinc/...    Up (healthy)
kafka-broker-2      confluentinc/...    Up (healthy) 
kafka-broker-3      confluentinc/...    Up (healthy)
zookeeper          confluentinc/...    Up (healthy)
```

**Step 3**: Test broker connectivity
```bash
telnet localhost 9092
# Should connect successfully, then exit with Ctrl+C
```

---

## Python Example

### Setup Instructions

**Step 1**: Navigate to example directory
```bash
cd examples/python
```

**Step 2**: Install dependencies
```bash
pip install kafka-python
```

**Step 3**: Run the example
```bash
python python_example.py
```

### Expected Output

**Startup phase**:
```
Kafka Python Demo
==================================================
Topic: python-demo-topic
Servers: ['localhost:9092', 'localhost:9093', 'localhost:9094']
==================================================
Starting consumer (waiting for messages)...
Press Ctrl+C to stop

Starting producer...
```

**Message production**:
```
Sent message 0: Hello from Python producer! Message #0
  Topic: python-demo-topic
  Partition: 1
  Offset: 0

Sent message 1: Hello from Python producer! Message #1
  Topic: python-demo-topic
  Partition: 0
  Offset: 0
```

**Message consumption**:
```
Received message:
  Key: key-0
  Value: {'id': 0, 'message': 'Hello from Python producer! Message #0', 'timestamp': '2025-09-14T10:30:45.123456', 'source': 'python-producer'}
  Topic: python-demo-topic
  Partition: 1
  Offset: 0
  Timestamp: 2025-09-14 10:30:45.123456
--------------------------------------------------
```

### Troubleshooting

| Error | Solution |
|-------|----------|
| `ModuleNotFoundError: No module named 'kafka'` | Run `pip install kafka-python` |
| `NoBrokersAvailable` | Check if Kafka is running with `docker-compose ps` |
| `KafkaTimeoutError` | Verify broker connectivity with `telnet localhost 9092` |
| `TopicAuthorizationFailedException` | Check broker logs: `docker-compose logs kafka-broker-1` |

---

## Java Example

### Setup Instructions

**Step 1**: Navigate to example directory
```bash
cd examples/java
```

**Step 2**: Download Kafka clients JAR
```bash
wget https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.6.0/kafka-clients-3.6.0.jar
```

**Step 3**: Compile the example
```bash
javac -cp ".:kafka-clients-3.6.0.jar" KafkaJavaExample.java
```
*Note: On Windows, use semicolon: `-cp ".;kafka-clients-3.6.0.jar"`*

**Step 4**: Run the example
```bash
java -cp ".:kafka-clients-3.6.0.jar" KafkaJavaExample
```

### Expected Output

**Initialization**:
```
Kafka Java Demo
===============
Topic: java-demo-topic
Servers: localhost:9092,localhost:9093,localhost:9094
===============

Starting consumer (waiting for messages)...
Press Ctrl+C to stop

Starting producer...
```

**Message exchange**:
```
Sent message 0:
  Key: key-0
  Value: {"id":0,"message":"Hello from Java producer! Message #0","timestamp":"2025-09-14T10:30:45.123","source":"java-producer"}
  Topic: java-demo-topic
  Partition: 2
  Offset: 0

Received message:
  Key: key-0
  Value: {"id":0,"message":"Hello from Java producer! Message #0","timestamp":"2025-09-14T10:30:45.123","source":"java-producer"}
  Topic: java-demo-topic
  Partition: 2
  Offset: 0
  Timestamp: 2025-09-14T10:30:45.123
--------------------------------------------------
```

### Troubleshooting

| Error | Solution |
|-------|----------|
| `ClassNotFoundException: KafkaProducer` | Ensure JAR is in classpath and downloaded correctly |
| Compilation errors | Check Java version (requires Java 8+) |
| `NoClassDefFoundError` at runtime | Verify runtime classpath includes the JAR file |
| Windows classpath issues | Use semicolon separator: `.;kafka-clients-3.6.0.jar` |

---

## Node.js Example

### Setup Instructions

**Step 1**: Navigate to example directory
```bash
cd examples/nodejs
```

**Step 2**: Install dependencies
```bash
npm install kafkajs
```

**Step 3**: Run the example
```bash
node nodejs-example.js
```

### Expected Output

**Startup**:
```
Kafka Node.js Demo
==================
Topic: nodejs-demo-topic
Servers: localhost:9092, localhost:9093, localhost:9094
==================

Starting consumer (waiting for messages)...
Press Ctrl+C to stop

Consumer connected to Kafka
Starting producer...
Producer connected to Kafka
```

**Message flow**:
```
Sent message 0:
  Key: key-0
  Value: Hello from Node.js producer! Message #0
  Topic: nodejs-demo-topic
  Partition: 0
  Offset: 0

Received message:
  Key: key-0
  Value: {
    "id": 0,
    "message": "Hello from Node.js producer! Message #0",
    "timestamp": "2025-09-14T10:30:45.123Z",
    "source": "nodejs-producer"
  }
  Topic: nodejs-demo-topic
  Partition: 0
  Offset: 0
  Timestamp: 2025-09-14T10:30:45.123Z
--------------------------------------------------
```

### Troubleshooting

| Error | Solution |
|-------|----------|
| `Cannot find module 'kafkajs'` | Run `npm install kafkajs` |
| `KafkaJSNonRetriableError` | Check Node.js version (requires 12+) |
| Connection timeout | Verify Kafka cluster is running |
| `ECONNREFUSED` | Check if firewall is blocking ports 9092-9094 |

---

## Go Example

### Setup Instructions

**Step 1**: Navigate to example directory
```bash
cd examples/go
```

**Step 2**: Initialize Go module
```bash
go mod init kafka-go-example
```

**Step 3**: Install dependencies
```bash
go get github.com/Shopify/sarama
```

**Step 4**: Run the example
```bash
go run go-example.go
```

### Expected Output

**Initialization**:
```
Kafka Go Demo
=============
Topic: go-demo-topic
Servers: [localhost:9092 localhost:9093 localhost:9094]
=============

Starting consumer (waiting for messages)...
Press Ctrl+C to stop

Consumer ready
Starting producer...
```

**Message production and consumption**:
```
Sent message 0:
  Key: key-0
  Value: Hello from Go producer! Message #0
  Topic: go-demo-topic
  Partition: 1
  Offset: 0

Received message:
  Key: key-0
  Value: {"id":0,"message":"Hello from Go producer! Message #0","timestamp":"2025-09-14T10:30:45Z","source":"go-producer"}
  Topic: go-demo-topic
  Partition: 1
  Offset: 0
  Timestamp: 2025-09-14T10:30:45Z
--------------------------------------------------
```

**Graceful shutdown**:
```
^C
Received interrupt signal, shutting down gracefully...
Consumer terminating
Producer terminating
All goroutines finished, exiting...
```

### Troubleshooting

| Error | Solution |
|-------|----------|
| `cannot find main module` | Run `go mod init kafka-go-example` |
| `package not in GOROOT` | Ensure Go 1.16+ and run `go mod download` |
| Build failures | Update sarama: `go get -u github.com/Shopify/sarama` |
| Connection refused | Check if CGO is enabled: `go env CGO_ENABLED` |

---

## Common Configuration

All examples use these settings:
- **Bootstrap servers**: `localhost:9092,localhost:9093,localhost:9094`
- **Producer settings**: `acks=all`, retries=3, idempotent=true
- **Consumer settings**: `auto-offset-reset=earliest`, auto-commit enabled
- **Message format**: JSON with `id`, `message`, `timestamp`, `source` fields

## Example Behavior

Each example follows this pattern:
1. Starts consumer in background
2. Waits 3 seconds for consumer initialization
3. Produces 10 messages with 2-second intervals
4. Shows real-time message consumption
5. Runs for approximately 30 seconds

## General Troubleshooting

### Kafka Cluster Issues

**Check cluster status**:
```bash
docker-compose ps
```

**View broker logs**:
```bash
docker-compose logs kafka-broker-1
```

**Restart cluster**:
```bash
docker-compose restart
```

**Complete reset** (deletes all data):
```bash
docker-compose down -v
docker-compose up -d
```

### Network Connectivity

**Test broker connections**:
```bash
telnet localhost 9092
telnet localhost 9093  
telnet localhost 9094
```

**Check port usage**:
```bash
netstat -tuln | grep ':909[2-4]'
```

### Topic Management

**List topics**:
```bash
docker-compose exec kafka-broker-1 kafka-topics --list --bootstrap-server localhost:9092
```

**Create topic manually**:
```bash
docker-compose exec kafka-broker-1 kafka-topics --create --topic my-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 2
```

**Delete topic**:
```bash
docker-compose exec kafka-broker-1 kafka-topics --delete --topic my-topic --bootstrap-server localhost:9092
```

### Consumer Groups

**List consumer groups**:
```bash
docker-compose exec kafka-broker-1 kafka-consumer-groups --list --bootstrap-server localhost:9092
```

**Check group status**:
```bash
docker-compose exec kafka-broker-1 kafka-consumer-groups --describe --group python-demo-group --bootstrap-server localhost:9092
```

## Cross-Language Testing

Run multiple examples simultaneously to see cross-language message exchange:

**Terminal 1**:
```bash
cd examples/python && python python_example.py
```

**Terminal 2**:
```bash
cd examples/nodejs && node nodejs-example.js  
```

**Terminal 3**:
```bash
cd examples/java && java -cp ".:kafka-clients-3.6.0.jar" KafkaJavaExample
```

All consumers will receive messages from all producers, demonstrating Kafka's language-agnostic nature.

## Performance Notes

- **Message latency**: 100-500ms due to batching and polling intervals
- **Throughput**: Examples prioritize reliability over performance
- **Resource usage**: Each example uses < 100MB RAM
- **Auto-creation**: Topics auto-created with default settings (1 partition, replication factor 1)