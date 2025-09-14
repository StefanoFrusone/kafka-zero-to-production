# 📚 Apache Kafka: Complete Guide - PART 2
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-000000?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Version](https://img.shields.io/badge/Version-3.x-blue?style=for-the-badge)](https://kafka.apache.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-green?style=for-the-badge)](https://www.apache.org/licenses/LICENSE-2.0)

> **PART 2: TECHNICAL OPERATION - How Kafka Works Under the Hood**

---

## 🔧 PART II - TECHNICAL OPERATION

### How Kafka Works

#### 🔄 The Complete Message Flow

Let's trace a message from producer to consumer:

**Step 1: Producer Sends Message**
```
1. Application creates Order object
2. Producer serializes to bytes
3. Producer determines target partition
4. Producer sends to partition leader broker
5. Leader writes to local log
6. Leader replicates to follower brokers
7. Leader sends acknowledgment to producer
```

**Step 2: Message Storage**
```
1. Broker appends message to log segment
2. Updates offset index for fast lookup
3. Applies compression if configured
4. Triggers replication to followers
5. Updates high water mark
```

**Step 3: Consumer Reads Message**
```
1. Consumer polls for new messages
2. Broker returns batch of messages
3. Consumer deserializes bytes to objects
4. Application processes messages
5. Consumer commits offset (marks as processed)
```

#### ⚡ Performance Characteristics

**Why is Kafka So Fast?**

1. **Sequential Disk Access**
```
Traditional Random Access:  ~150 IOPS
Kafka Sequential Access:    ~600MB/sec+

• Kafka only appends to log files
• No random seeks or updates
• Operating system page cache optimization
• Zero-copy data transfer
```

2. **Efficient Networking**
```
• Batch processing of messages
• Compression reduces network overhead
• Zero-copy transfers (sendfile system call)
• Persistent connections
```

3. **Smart Partitioning**
```
• Parallel processing across partitions
• Consumer group load balancing
• Horizontal scaling capabilities
• Independent partition leaders
```

**Performance Numbers (Typical Hardware):**
```
📊 Throughput:  2M+ messages/second per broker
⏱️ Latency:    <5ms end-to-end
💾 Storage:    100TB+ per broker
🔗 Connections: 10,000+ concurrent clients
```

#### 🎯 Message Lifecycle

```
PRODUCER                KAFKA CLUSTER               CONSUMER
    │                        │                         │
    ▼                        │                         │
┌─────────┐                 │                         │
│ Msg A   │──── Serialize ──▶│                         │
└─────────┘                 │                         │
    │                       │                         │
    ▼                       │                         │
┌─────────┐                 │                         │
│ Bytes   │──── Network ────▶│                         │
└─────────┘                 │                         │
                            ▼                         │
                    ┌─────────────┐                  │
                    │ Partition   │                  │
                    │ Leader      │                  │
                    │ [A][B][C]   │                  │
                    └─────────────┘                  │
                            │                        │
                            ▼                        │
                    ┌─────────────┐                  │
                    │ Replicas    │                  │
                    │ [A][B][C]   │                  │
                    └─────────────┘                  │
                            │                        │
                            └──── Network ──────────▶│
                                                     ▼
                                            ┌─────────┐
                                            │ Bytes   │
                                            └─────────┘
                                                     │
                                                     ▼
                                            ┌─────────┐
                                            │ Msg A   │ ← Deserialize
                                            └─────────┘
```

---

### Topics and Partitions

#### 📂 Topic Design Principles

**1. Topic Granularity**
```
🎯 Good Granularity:
- user.registration.events
- product.catalog.updates  
- payment.success.notifications
- order.status.changes

❌ Too Coarse:
- all.user.events (too broad)
- general.notifications (lacks context)

❌ Too Fine:
- user.123.profile.update (too specific)
- product.456.price.change (not scalable)
```

**2. Topic Lifecycle Management**
```
Development → Staging → Production

• Use topic naming conventions
• Configure appropriate retention
• Plan for schema evolution
• Consider data privacy requirements
```

#### 🗂️ Partition Strategy Deep Dive

**How Many Partitions?**
```
General Rules:
• Start with (target throughput / partition throughput)
• Consider consumer parallelism needs
• Account for future growth
• Monitor and adjust based on performance

Example Calculation:
Target: 100,000 messages/second
Per partition: 10,000 messages/second
Recommended: 10-15 partitions (with growth buffer)
```

**Partition Key Selection:**
```java
// Example: E-commerce platform

// ✅ Good: Customer ID (balanced distribution)
producer.send(new ProducerRecord<>("orders", 
    order.getCustomerId(),  // Partition key
    order));

// ✅ Good: Product Category (grouped processing)
producer.send(new ProducerRecord<>("product-updates", 
    product.getCategory(),  // Electronics, Books, etc.
    product));

// ❌ Poor: Timestamp (hot partitioning)
producer.send(new ProducerRecord<>("events", 
    System.currentTimeMillis(),  // All go to same partition
    event));
```

**Partition Rebalancing:**
```
When Consumer Group Changes:
1. New consumer joins group
2. Existing consumer leaves group  
3. Consumer fails health check
4. New partitions added to topic

Rebalancing Process:
1. Group coordinator triggers rebalance
2. All consumers stop processing
3. Partition assignment algorithm runs
4. Consumers resume with new assignments
5. Offsets are committed/restored
```

#### 📈 Scaling Patterns

**Horizontal Scaling:**
```
Initial Setup (Low Traffic):
Topic: user-events
Partitions: 3
Consumers: 1-3

Growing Business (Medium Traffic):
Topic: user-events  
Partitions: 12
Consumers: 4-12

Enterprise Scale (High Traffic):
Topic: user-events
Partitions: 50+
Consumers: 10-50
```

**Vertical vs Horizontal Scaling:**
```
🔺 Vertical Scaling (Scale Up):
• Bigger brokers (more CPU/RAM/disk)
• Limited by single machine capacity
• More expensive
• Single points of failure

↔️ Horizontal Scaling (Scale Out):
• More brokers in cluster
• Linear scalability
• Better fault tolerance
• Kafka's natural scaling model
```

#### 🎯 Partition Internals

**Partition Structure:**
```
Partition Directory: /var/kafka-logs/orders-0/
├── 00000000000000000000.log        # Log segment (1GB)
├── 00000000000000000000.index      # Offset index
├── 00000000000000000000.timeindex  # Time index
├── 00000000000001000000.log        # Next segment
├── 00000000000001000000.index      # Next offset index
└── leader-epoch-checkpoint         # Leader election info

Each Log Segment Contains:
• Batches of messages
• Offset for each message
• Timestamp information
• Checksums for integrity
```

**Message Format in Log:**
```
Message Format (Binary):
┌────────────────────────────────────────────────────────────┐
│ Offset │ Size │ CRC │ Magic │ Attributes │ Key │ Value     │
│   8B   │  4B  │ 4B  │  1B   │     1B     │ ?B  │  ?B       │
└────────────────────────────────────────────────────────────┘

Batch Format (Kafka 2.0+):
┌────────────────────────────────────────────────────────────┐
│ Base Offset │ Length │ CRC │ Magic │ Attributes │ Records  │
│     8B      │   4B   │ 4B  │  1B   │     4B     │   ?B     │
└────────────────────────────────────────────────────────────┘
```

---

### Producers and Consumers

#### 📤 Producer Deep Dive

**Producer Workflow:**
```
Application Code
      ↓
┌─────────────────┐
│ Producer Client │
│                 │
│ 1. Serialize    │ ← Convert object to bytes
│ 2. Partition    │ ← Determine target partition  
│ 3. Batch        │ ← Group messages for efficiency
│ 4. Compress     │ ← Reduce network usage
│ 5. Send         │ ← Network call to broker
└─────────────────┘
      ↓
   Kafka Broker
```

**Producer Configuration Strategies:**

**High Throughput Setup:**
```properties
# Prioritize speed over latency
batch.size=65536                   # Larger batches
linger.ms=20                       # Wait longer to fill batches
compression.type=snappy            # Fast compression
acks=1                             # Don't wait for all replicas
buffer.memory=134217728            # Large buffer (128MB)
```

**High Reliability Setup:**
```properties
# Prioritize durability over speed
acks=all                           # Wait for all replicas
retries=Integer.MAX_VALUE          # Retry indefinitely
enable.idempotence=true            # Prevent duplicates
max.in.flight.requests.per.connection=1  # Maintain order
```

**Balanced Setup (Most Common):**
```properties
# Balance between throughput and reliability
batch.size=32768                   # 32KB batches
linger.ms=10                       # Small wait time
acks=all                           # Full acknowledgment
retries=3                          # Reasonable retry count
compression.type=lz4               # Good compression ratio
```

#### 📥 Consumer Deep Dive

**Consumer Workflow:**
```
Kafka Broker
      ↓
┌─────────────────┐
│ Consumer Client │
│                 │
│ 1. Poll         │ ← Request messages from broker
│ 2. Deserialize  │ ← Convert bytes to objects
│ 3. Process      │ ← Application business logic
│ 4. Commit       │ ← Mark messages as processed
└─────────────────┘
      ↓
Application Code
```

**Consumer Group Patterns:**

**1. Competing Consumers (Load Balancing):**
```
Topic: order-processing (6 partitions)
Group: order-processors

Partition 0 → Consumer A
Partition 1 → Consumer A  
Partition 2 → Consumer B
Partition 3 → Consumer B
Partition 4 → Consumer C
Partition 5 → Consumer C

Result: Workload distributed evenly
```

**2. Fan-out (Publish-Subscribe):**
```
Topic: user-events

Group: analytics-service
├── Consumer A (real-time dashboard)

Group: email-service  
├── Consumer B (welcome emails)

Group: recommendation-service
├── Consumer C (ML model training)

Result: Each service gets all events
```

**3. Stream Processing Pipeline:**
```
Raw Data → Kafka → Processing → Kafka → Analytics

user-clicks (Topic 1)
     ↓
Stream Processor (Consumer + Producer)
     ↓  
user-sessions (Topic 2)
     ↓
Analytics Consumer
```

**Consumer Configuration Strategies:**

**Low Latency Setup:**
```properties
# Get messages as quickly as possible
fetch.min.bytes=1                  # Don't wait to fill batches
fetch.max.wait.ms=10               # Short wait time
max.poll.records=100               # Small poll batches
enable.auto.commit=true            # Auto-commit offsets
auto.commit.interval.ms=1000       # Frequent commits
```

**High Throughput Setup:**
```properties
# Process large volumes efficiently  
fetch.min.bytes=65536              # Wait for larger batches
fetch.max.wait.ms=500              # Longer wait time
max.poll.records=5000              # Large poll batches
enable.auto.commit=false           # Manual commit control
```

**Exactly-Once Processing Setup:**
```properties
# Guarantee no duplicate processing
enable.auto.commit=false           # Manual offset management
isolation.level=read_committed     # Only read committed messages
# + Transactional processing in application code
```

#### 🔄 Offset Management

**What are Offsets?**
```
Partition: user-events-0

Offset:  0    1    2    3    4    5    6
Message: [A] [B] [C] [D] [E] [F] [G]
                    ↑
            Consumer Position
            
Consumer has processed A, B, C
Next poll will return messages D, E, F, G...
```

**Offset Storage Evolution:**
```
Kafka < 0.9: ZooKeeper
• /consumers/{group}/offsets/{topic}/{partition}
• High ZooKeeper load
• Performance bottleneck

Kafka 0.9+: Internal Topic
• __consumer_offsets topic
• Better performance  
• Automatic cleanup
• Transactional support
```

**Offset Commit Strategies:**

**1. Auto-commit (Default):**
```java
props.put("enable.auto.commit", "true");
props.put("auto.commit.interval.ms", "5000");

// Offsets committed automatically every 5 seconds
// Simple but risk of duplicate processing on failure
```

**2. Manual Synchronous Commit:**
```java
props.put("enable.auto.commit", "false");

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        processRecord(record);
    }
    consumer.commitSync();  // Block until commit succeeds
}
```

**3. Manual Asynchronous Commit:**
```java
consumer.commitAsync((offsets, exception) -> {
    if (exception != null) {
        log.error("Commit failed for offsets {}", offsets, exception);
        // Implement retry logic
    }
});
```

**4. Exactly-Once with Transactions:**
```java
producer.initTransactions();

try {
    producer.beginTransaction();
    
    // Process messages and send results
    for (ConsumerRecord<String, String> record : records) {
        String result = processRecord(record);
        producer.send(new ProducerRecord<>("output-topic", result));
    }
    
    // Commit both consumption and production
    producer.sendOffsetsToTransaction(offsets, "consumer-group");
    producer.commitTransaction();
    
} catch (Exception e) {
    producer.abortTransaction();
}
```

#### ⚖️ Consumer Rebalancing Deep Dive

**Rebalance Triggers:**
```
1. Consumer joins group
2. Consumer leaves group (graceful shutdown)
3. Consumer fails (session timeout)
4. New partitions added to subscribed topics
5. Consumer subscription changes
```

**Rebalance Process:**
```
Step 1: Rebalance Triggered
├── Group Coordinator detects change
└── Sends REBALANCE_IN_PROGRESS to all consumers

Step 2: Consumers Prepare
├── Stop message processing
├── Commit current offsets
└── Send JoinGroup request to coordinator

Step 3: Partition Assignment
├── Coordinator collects all JoinGroup requests
├── Selects assignment strategy (range, round-robin, sticky)
└── Sends assignment to group leader

Step 4: Sync Assignment
├── Leader computes partition assignment
├── Sends assignment back to coordinator
└── Coordinator distributes assignment to all members

Step 5: Resume Processing
├── Consumers receive new assignment
├── Seek to last committed offsets
└── Resume normal processing
```

**Assignment Strategies:**

**Range Assignor (Default):**
```
Topic: orders (10 partitions)
Consumers: 3

Consumer A: [0, 1, 2, 3]
Consumer B: [4, 5, 6]  
Consumer C: [7, 8, 9]

Pros: Simple, predictable
Cons: Uneven distribution with multiple topics
```

**Round Robin Assignor:**
```
Topic: orders (10 partitions)
Consumers: 3

Consumer A: [0, 3, 6, 9]
Consumer B: [1, 4, 7]
Consumer C: [2, 5, 8]

Pros: More even distribution
Cons: Can break semantic partitioning
```

**Sticky Assignor:**
```
Before Rebalance:
Consumer A: [0, 1, 2]
Consumer B: [3, 4, 5]
Consumer C: [6, 7, 8, 9]

After Consumer B Leaves:
Consumer A: [0, 1, 2, 3]    ← Keeps original + 1 new
Consumer C: [6, 7, 8, 9, 4, 5] ← Keeps original + 2 new

Pros: Minimizes partition movement
Cons: More complex algorithm
```

---

### Brokers and Clusters

#### 🏢 Broker Responsibilities

Each Kafka broker is a **server** that handles:

**1. 📁 Data Storage**
```
• Stores partition replicas on local disk
• Manages log segments and indexes  
• Handles log compaction and cleanup
• Maintains metadata about partitions
```

**2. 🌐 Network Service**
```
• Accepts producer requests (writes)
• Serves consumer requests (reads)
• Handles administrative requests
• Communicates with other brokers
```

**3. 👑 Leadership Management**
```
• Acts as leader for assigned partitions
• Coordinates writes with follower replicas
• Handles leader election during failures
• Maintains in-sync replica sets
```

**4. 🔄 Replication**
```
• Replicates data to/from other brokers
• Maintains consistency across replicas
• Handles follower catching up after failures
• Reports replication lag metrics
```

#### 🏗️ Cluster Architecture

**Typical 3-Broker Cluster:**
```
                    KAFKA CLUSTER
    ┌─────────────────────────────────────────────────────┐
    │                                                     │
    │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │
    │  │   Broker 1  │  │   Broker 2  │  │   Broker 3  │ │
    │  │   (ID: 1)   │  │   (ID: 2)   │  │   (ID: 3)   │ │
    │  │             │  │             │  │             │ │
    │  │ • orders-0  │  │ • orders-1  │  │ • orders-2  │ │
    │  │   (Leader)  │  │   (Leader)  │  │   (Leader)  │ │
    │  │ • users-1   │  │ • users-2   │  │ • users-0   │ │
    │  │   (Follower)│  │   (Follower)│  │   (Follower)│ │
    │  │ • logs-2    │  │ • logs-0    │  │ • logs-1    │ │
    │  │   (Follower)│  │   (Follower)│  │   (Follower)│ │
    │  └─────────────┘  └─────────────┘  └─────────────┘ │
    └─────────────────────────────────────────────────────┘
                                │
                    ┌─────────────────────────┐
                    │       ZooKeeper         │
                    │   (Cluster Metadata)    │
                    └─────────────────────────┘
```

**Broker Configuration Example:**
```properties
# Broker Identity
broker.id=1                           # Unique broker ID
listeners=PLAINTEXT://localhost:9092   # Client connection endpoint

# Storage
log.dirs=/var/kafka-logs              # Data directory
num.partitions=3                      # Default partitions for new topics
default.replication.factor=3          # Default replication factor

# Network
num.network.threads=8                 # Threads handling network requests
num.io.threads=16                     # Threads handling disk I/O
socket.send.buffer.bytes=102400       # Network buffer sizes
socket.receive.buffer.bytes=102400

# Replication
min.insync.replicas=2                 # Minimum replicas for writes
unclean.leader.election.enable=false  # Prevent data loss

# Log Management
log.retention.hours=168               # Keep data for 7 days
log.segment.bytes=1073741824          # 1GB log segments
log.cleanup.policy=delete             # Delete old data
```

#### 🔄 Cluster Membership

**How Brokers Join a Cluster:**
```
1. Broker starts up with cluster configuration
2. Connects to ZooKeeper ensemble
3. Registers itself with unique broker.id
4. ZooKeeper notifies other brokers of new member
5. Controller broker assigns partitions to new broker
6. New broker starts serving assigned partitions
```

**Dynamic Broker Management:**
```bash
# Add new broker to existing cluster
kafka-configs --bootstrap-server localhost:9092 \
              --entity-type brokers \
              --entity-name 4 \
              --alter --add-config 'log.dirs=/var/kafka-logs-4'

# Reassign partitions to new broker
kafka-reassign-partitions --bootstrap-server localhost:9092 \
                         --reassignment-json-file reassignment.json \
                         --execute
```

#### 🎯 Controller Broker

**Special Role: Cluster Controller**
```
One broker acts as the "controller" - the cluster's brain:

Responsibilities:
• Partition leader election
• Broker failure detection
• Metadata management
• Topic creation/deletion
• Partition reassignment coordination
```

**Controller Election Process:**
```
1. All brokers try to create /controller znode in ZooKeeper
2. First broker to create it becomes controller
3. Controller writes its ID and epoch to znode
4. Other brokers watch the znode for changes
5. If controller fails, remaining brokers compete for leadership
```

**Controller Failover:**
```
Normal State:
Broker 1 (Controller) ← Manages cluster metadata
Broker 2              ← Regular broker
Broker 3              ← Regular broker

After Broker 1 Fails:
Broker 1              ← Offline
Broker 2 (Controller) ← New controller elected
Broker 3              ← Regular broker
```

---

### ZooKeeper and Metadata

#### 🗄️ ZooKeeper's Role

**What is ZooKeeper?**
```
ZooKeeper is a centralized service for:
• Configuration management
• Distributed coordination
• Leader election
• Service discovery
• Distributed locking
```

**ZooKeeper in Kafka Context:**
```
             ZooKeeper Ensemble
    ┌─────────────────────────────────────┐
    │                                     │
    │  ┌─────────┐  ┌─────────┐  ┌──────┐ │
    │  │ ZK Node │  │ ZK Node │  │ ZK   │ │
    │  │    1    │  │    2    │  │ Node │ │
    │  │(Leader) │  │(Follower│  │  3   │ │
    │  │         │  │)        │  │(Foll)│ │
    │  └─────────┘  └─────────┘  └──────┘ │
    └─────────────────────────────────────┘
                     │
              ┌─────────────────────┐
              │                     │
              ▼                     ▼
    ┌─────────────────┐    ┌─────────────────┐
    │ Kafka Cluster   │    │     Clients     │
    │ (Brokers)       │    │ (Producers/     │
    │                 │    │  Consumers)     │
    └─────────────────┘    └─────────────────┘
```

**ZooKeeper Data Structure:**
```
ZooKeeper Namespace (ZNodes):

/
├── cluster
├── brokers/
│   ├── ids/
│   │   ├── 1        ← Broker 1 info
│   │   ├── 2        ← Broker 2 info  
│   │   └── 3        ← Broker 3 info
│   └── topics/
│       ├── orders   ← Topic metadata
│       ├── users    ← Topic metadata
│       └── logs     ← Topic metadata
├── controller       ← Current controller broker
├── config/
│   ├── topics/      ← Topic configurations
│   └── brokers/     ← Broker configurations
└── consumers/       ← Consumer group info (legacy)
```

#### 🎛️ Metadata Management

**What Metadata is Stored:**

**1. Cluster Membership**
```json
// /brokers/ids/1
{
  "listener_security_protocol_map": {"PLAINTEXT":"PLAINTEXT"},
  "endpoints": ["PLAINTEXT://kafka-broker-1:9092"],
  "rack": null,
  "jmx_port": 9101,
  "host": "kafka-broker-1",
  "timestamp": "1640995200000",
  "port": 9092,
  "version": 4
}
```

**2. Topic Configuration**
```json
// /config/topics/orders
{
  "version": 1,
  "config": {
    "cleanup.policy": "delete",
    "retention.ms": "604800000",
    "segment.ms": "86400000",
    "min.insync.replicas": "2"
  }
}
```

**3. Partition Assignment**
```json
// /brokers/topics/orders
{
  "version": 1,
  "partitions": {
    "0": [1, 2, 3],    // Partition 0: Leader=1, Replicas=[1,2,3]
    "1": [2, 3, 1],    // Partition 1: Leader=2, Replicas=[2,3,1]  
    "2": [3, 1, 2]     // Partition 2: Leader=3, Replicas=[3,1,2]
  }
}
```

#### 🔄 KRaft: ZooKeeper Replacement

**The Future: KRaft (Kafka Raft)**
```
Kafka 2.8+ introduces KRaft mode:

Benefits:
✅ Simplified deployment (no ZooKeeper needed)
✅ Faster startup times
✅ Better scalability (millions of partitions)
✅ Stronger consistency guarantees
✅ Simplified operations

Migration Path:
1. Current: Kafka + ZooKeeper
2. Hybrid: Kafka supports both modes
3. Future: KRaft-only deployments
```

**KRaft Architecture:**
```
         KRaft-based Kafka Cluster
    ┌─────────────────────────────────────────┐
    │                                         │
    │ ┌─────────┐ ┌─────────┐ ┌─────────────┐ │
    │ │Controller│ │Controller│ │ Controller  │ │
    │ │ Broker 1 │ │ Broker 2 │ │  Broker 3   │ │
    │ │(Leader)  │ │(Follower)│ │ (Follower)  │ │
    │ └─────────┘ └─────────┘ └─────────────┘ │
    │                                         │
    │ ┌─────────┐ ┌─────────┐ ┌─────────────┐ │
    │ │ Broker 4│ │ Broker 5│ │  Broker 6   │ │
    │ │ (Data)  │ │ (Data)  │ │  (Data)     │ │
    │ └─────────┘ └─────────┘ └─────────────┘ │
    └─────────────────────────────────────────┘
```

**KRaft Benefits in Practice:**
```
Startup Time Comparison:
• ZooKeeper mode: 40+ seconds for large clusters
• KRaft mode: <10 seconds for same cluster

Scalability Improvements:
• ZooKeeper mode: ~200K partitions max
• KRaft mode: 1M+ partitions supported

Operational Simplicity:
• ZooKeeper mode: Manage two systems
• KRaft mode: Single system to manage
```

---

## 🎯 Key Takeaways from Part 2

✅ **Message Flow**: Producer → Serialization → Partitioning → Broker → Consumer → Deserialization

✅ **Performance**: Sequential disk access, batching, compression, and zero-copy transfers

✅ **Topics & Partitions**: Design for scalability, choose partition keys wisely, plan for growth

✅ **Producers**: Configure for throughput vs reliability, understand batching and compression

✅ **Consumers**: Master offset management, consumer groups, and rebalancing strategies

✅ **Brokers**: Understand leadership, replication, and cluster membership

✅ **ZooKeeper**: Centralized coordination, metadata management, moving to KRaft

---

**🔜 Coming Next: PART 3 - ADVANCED ARCHITECTURE**
- Replication and fault tolerance mechanisms
- Data consistency and transaction support
- Partitioning strategies and scalability patterns
- Serialization and schema evolution
- Security implementation (SSL, SASL, ACLs)

---

*Part 2 provides the technical foundation you need to understand how Kafka operates internally. This knowledge is crucial for making informed decisions about configuration, troubleshooting, and optimization.*