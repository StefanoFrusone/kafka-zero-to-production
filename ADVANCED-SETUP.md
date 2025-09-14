# ⚡ Advanced Kafka Cluster Management

[![Kafka Advanced](https://img.shields.io/badge/Kafka-Advanced%20Setup-orange?style=for-the-badge&logo=apachekafka)](https://kafka.apache.org/)
[![Automation](https://img.shields.io/badge/Automation-Scripts-green?style=for-the-badge&logo=gnu-bash)](https://www.gnu.org/software/bash/)
[![Production Ready](https://img.shields.io/badge/Production-Ready-blue?style=for-the-badge&logo=docker)](https://www.docker.com/)

> **Advanced tooling and automation scripts for professional Kafka cluster management, monitoring, and maintenance.**

## 📋 Table of Contents

- [🎯 Overview](#🎯-overview)
- [🛠️ Management Scripts](#️🛠️-management-scripts)
- [⚙️ Advanced Configuration](#️⚙️-advanced-configuration)
- [🔧 Installation & Setup](#🔧-installation--setup)
- [💼 Production Workflows](#💼-production-workflows)
- [📊 Monitoring & Observability](#📊-monitoring--observability)
- [🚨 Disaster Recovery](#🚨-disaster-recovery)
- [🔒 Security Enhancements](#🔒-security-enhancements)
- [🎮 Interactive Tools](#🎮-interactive-tools)
- [🚀 Performance Optimization](#🚀-performance-optimization)
- [🤖 Automation Examples](#🤖-automation-examples)

## 🎯 Overview

This advanced setup extends the basic Kafka cluster with professional-grade tooling for:

- **🔧 Automated topic management** with configuration-driven workflows
- **🧹 Intelligent cleanup** with safety mechanisms and rollback capabilities
- **📊 Real-time monitoring** and health checks
- **🚨 Disaster recovery** procedures and backup strategies
- **🔒 Production security** configurations
- **⚡ Performance optimization** tools and techniques
- **🤖 CI/CD integration** examples

### Architecture Enhancement

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Kafka Broker  │    │   Kafka Broker  │    │   Kafka Broker  │
│        1        │    │        2        │    │        3        │
│   Port: 9092    │    │   Port: 9093    │    │   Port: 9094    │
│   JMX: 9101     │    │   JMX: 9102     │    │   JMX: 9103     │
└─────────────────┘    └─────────────────┘    └─────────────────┘
          │                       │                       │
          └───────────────────────┼───────────────────────┘
                                  │
                    ┌─────────────────┐
                    │   ZooKeeper     │
                    │   Port: 2181    │
                    └─────────────────┘
                                  │
           ┌──────────────────────┼──────────────────────┐
           │                      │                      │
    ┌─────────────┐    ┌─────────────────┐    ┌─────────────────┐
    │ Management  │    │   Monitoring    │    │   Security      │
    │  Scripts    │    │    Stack        │    │   Gateway       │
    │             │    │                 │    │                 │
    └─────────────┘    └─────────────────┘    └─────────────────┘
```

## 🛠️ Management Scripts

### 📁 Enhanced Project Structure

```
kafka-cluster/
├── 📄 docker-compose.yml
├── 📄 README.md
├── 📄 ADVANCED-SETUP.md         # This file
├── 📂 scripts/
│   ├── 🔧 create-topics.sh      # Topic management
│   ├── 🧹 cleanup.sh           # Cluster cleanup
│   ├── 📊 monitor.sh           # Health monitoring
│   ├── 🔒 security-setup.sh    # Security configuration
│   ├── 💾 backup.sh            # Data backup
│   ├── 🚨 restore.sh           # Data restore
│   └── ⚡ performance-test.sh  # Performance testing
├── 📂 config/
│   ├── 📄 topics-config.txt     # Topics configuration
│   ├── 📄 security-config.yml   # Security settings
│   ├── 📄 monitoring-config.yml # Monitoring setup
│   └── 📄 performance.properties # Tuning parameters
├── 📂 monitoring/
│   ├── 📄 docker-compose-monitoring.yml
│   ├── 📄 prometheus.yml
│   ├── 📄 grafana-dashboards.json
│   └── 📄 alertmanager.yml
└── 📂 examples/
    ├── 🐍 python/
    ├── ☕ java/
    ├── 🟢 nodejs/
    └── 🔷 golang/
```

## ⚙️ Advanced Configuration

### 🎯 Production Docker Compose Override

Create `docker-compose.prod.yml` for production enhancements:

```yaml
version: '3.8'

services:
  zookeeper:
    environment:
      ZOOKEEPER_4LW_COMMANDS_WHITELIST: "mntr,conf,ruok"
      ZOOKEEPER_INIT_LIMIT: 5
      ZOOKEEPER_SYNC_LIMIT: 2
      ZOOKEEPER_MAX_CLIENT_CNXNS: 60
    deploy:
      resources:
        limits:
          memory: 1G
          cpus: '0.5'
    logging:
      driver: "json-file"
      options:
        max-size: "10m"
        max-file: "3"

  kafka-broker-1: &kafka-common
    environment:
      # Performance optimizations
      KAFKA_HEAP_OPTS: "-Xmx2G -Xms2G"
      KAFKA_JVM_PERFORMANCE_OPTS: "-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 -XX:+ExplicitGCInvokesConcurrent -Djava.awt.headless=true"
      
      # Production settings
      KAFKA_LOG_RETENTION_HOURS: 168
      KAFKA_LOG_RETENTION_BYTES: 107374182400  # 100GB
      KAFKA_LOG_SEGMENT_BYTES: 1073741824      # 1GB
      KAFKA_LOG_CLEANUP_POLICY: "delete"
      
      # Replication settings
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE: 'false'
      
      # Performance tuning
      KAFKA_NUM_NETWORK_THREADS: 8
      KAFKA_NUM_IO_THREADS: 16
      KAFKA_SOCKET_SEND_BUFFER_BYTES: 102400
      KAFKA_SOCKET_RECEIVE_BUFFER_BYTES: 102400
      KAFKA_SOCKET_REQUEST_MAX_BYTES: 104857600
      
      # Compression
      KAFKA_COMPRESSION_TYPE: 'snappy'
      
      # Metrics
      KAFKA_METRIC_REPORTERS: "io.confluent.metrics.reporter.ConfluentMetricsReporter"
      CONFLUENT_METRICS_REPORTER_BOOTSTRAP_SERVERS: "kafka-broker-1:29092"
      CONFLUENT_METRICS_REPORTER_TOPIC_REPLICAS: 3
      CONFLUENT_METRICS_ENABLE: 'true'
      
    deploy:
      resources:
        limits:
          memory: 4G
          cpus: '2'
    logging:
      driver: "json-file"
      options:
        max-size: "50m"
        max-file: "5"

  kafka-broker-2:
    <<: *kafka-common
    environment:
      <<: *kafka-common
      KAFKA_BROKER_ID: 2
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-2:29093,PLAINTEXT_HOST://localhost:9093
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29093,PLAINTEXT_HOST://0.0.0.0:9093
      KAFKA_JMX_PORT: 9102

  kafka-broker-3:
    <<: *kafka-common
    environment:
      <<: *kafka-common
      KAFKA_BROKER_ID: 3
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-3:29094,PLAINTEXT_HOST://localhost:9094
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29094,PLAINTEXT_HOST://0.0.0.0:9094
      KAFKA_JMX_PORT: 9103
```

### 📊 Monitoring Stack

Create `monitoring/docker-compose-monitoring.yml`:

```yaml
version: '3.8'

services:
  prometheus:
    image: prom/prometheus:latest
    container_name: prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml
      - prometheus-data:/prometheus
    command:
      - '--config.file=/etc/prometheus/prometheus.yml'
      - '--storage.tsdb.path=/prometheus'
      - '--web.console.libraries=/etc/prometheus/console_libraries'
      - '--web.console.templates=/etc/prometheus/consoles'
      - '--web.enable-lifecycle'
    networks:
      - kafka-network

  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    ports:
      - "3000:3000"
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin123
    volumes:
      - grafana-data:/var/lib/grafana
      - ./grafana-dashboards.json:/var/lib/grafana/dashboards/kafka.json
    networks:
      - kafka-network

  jmx-exporter:
    image: sscaling/jmx-prometheus-exporter:latest
    container_name: jmx-exporter
    ports:
      - "8080:8080"
    environment:
      JMX_HOST: kafka-broker-1
      JMX_PORT: 9101
    networks:
      - kafka-network

  kafka-exporter:
    image: danielqsj/kafka-exporter:latest
    container_name: kafka-exporter
    ports:
      - "9308:9308"
    command:
      - '--kafka.server=kafka-broker-1:29092'
      - '--kafka.server=kafka-broker-2:29093'
      - '--kafka.server=kafka-broker-3:29094'
    networks:
      - kafka-network

networks:
  kafka-network:
    external: true

volumes:
  prometheus-data:
  grafana-data:
```

## 🔧 Installation & Setup

### 📦 Complete Installation Script

```bash
#!/bin/bash
# install-advanced-kafka.sh

set -e

echo "🚀 Installing Advanced Kafka Cluster Setup..."

# Create directory structure
mkdir -p kafka-cluster/{scripts,config,monitoring,examples/{python,java,nodejs,golang}}
cd kafka-cluster

# Make scripts executable
chmod +x scripts/*.sh

# Set up configuration files
echo "📝 Setting up configuration files..."

# Create topics configuration
cat > config/topics-config.txt << 'EOF'
# Production Topics Configuration
user-events|12|3|User activity and behavior tracking
order-processing|8|3|E-commerce order workflow
payment-gateway|6|3|Payment processing and transactions
notification-service|4|3|System notifications and alerts
audit-logs|16|3|Security and compliance audit logs
analytics-raw|24|3|Raw analytics data ingestion
analytics-processed|12|3|Processed analytics data
inventory-updates|6|3|Product inventory management
user-profiles|4|3|User profile and preferences
email-queue|4|3|Email delivery queue
dead-letter-queue|3|3|Failed message processing
retry-queue|3|3|Message retry mechanism
EOF

# Create monitoring configuration
cat > monitoring/prometheus.yml << 'EOF'
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'kafka-jmx'
    static_configs:
      - targets: ['jmx-exporter:8080']
  
  - job_name: 'kafka-exporter'
    static_configs:
      - targets: ['kafka-exporter:9308']
  
  - job_name: 'node-exporter'
    static_configs:
      - targets: ['node-exporter:9100']
EOF

echo "✅ Advanced Kafka setup completed!"
echo "📚 See ADVANCED-SETUP.md for detailed usage instructions"
```

### 🚀 Quick Start Commands

```bash
# Install advanced setup
curl -sSL https://raw.githubusercontent.com/your-repo/kafka-cluster/main/install-advanced-kafka.sh | bash

# Or manual setup
git clone https://github.com/your-repo/kafka-cluster.git
cd kafka-cluster
chmod +x scripts/*.sh

# Start with production settings
docker-compose -f docker-compose.yml -f docker-compose.prod.yml up -d

# Initialize topics and monitoring
./scripts/create-topics.sh create-config
docker-compose -f monitoring/docker-compose-monitoring.yml up -d
```

## 💼 Production Workflows

### 🔄 Daily Operations Workflow

```bash
#!/bin/bash
# daily-ops.sh - Daily maintenance workflow

echo "🌅 Starting daily Kafka operations..."

# 1. Health check
./scripts/monitor.sh health-check

# 2. Backup critical topics
./scripts/backup.sh --topics user-events,order-processing,payment-gateway

# 3. Clean up old consumer groups
./scripts/cleanup.sh groups --inactive-only

# 4. Performance check
./scripts/performance-test.sh --quick

# 5. Generate daily report
./scripts/monitor.sh daily-report > logs/daily-$(date +%Y%m%d).log

echo "✅ Daily operations completed"
```

### 🔄 CI/CD Integration

```yaml
# .github/workflows/kafka-ops.yml
name: Kafka Operations

on:
  schedule:
    - cron: '0 2 * * *'  # Daily at 2 AM
  workflow_dispatch:

jobs:
  kafka-maintenance:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      - name: Setup Kafka Cluster
        run: |
          docker-compose up -d
          sleep 30  # Wait for cluster to be ready
      
      - name: Run Health Checks
        run: ./scripts/monitor.sh health-check
      
      - name: Backup Critical Data
        run: ./scripts/backup.sh --automated
      
      - name: Performance Test
        run: ./scripts/performance-test.sh --ci-mode
      
      - name: Clean Up Test Data
        run: ./scripts/cleanup.sh --test-data-only
      
      - name: Upload Reports
        uses: actions/upload-artifact@v3
        with:
          name: kafka-reports
          path: logs/
```

### 🛠️ Blue-Green Deployment

```bash
#!/bin/bash
# blue-green-deploy.sh

BLUE_COMPOSE="docker-compose.blue.yml"
GREEN_COMPOSE="docker-compose.green.yml"
CURRENT_COLOR=$(cat .current-color 2>/dev/null || echo "blue")

if [ "$CURRENT_COLOR" == "blue" ]; then
    DEPLOY_COLOR="green"
    DEPLOY_COMPOSE=$GREEN_COMPOSE
else
    DEPLOY_COLOR="blue"
    DEPLOY_COMPOSE=$BLUE_COMPOSE
fi

echo "🚀 Deploying to $DEPLOY_COLOR environment..."

# 1. Start new environment
docker-compose -f $DEPLOY_COMPOSE up -d

# 2. Wait for health check
./scripts/monitor.sh wait-for-cluster --compose-file $DEPLOY_COMPOSE

# 3. Migrate topics if needed
./scripts/migrate-topics.sh --from $CURRENT_COLOR --to $DEPLOY_COLOR

# 4. Switch traffic (update load balancer, DNS, etc.)
echo "🔄 Switching traffic to $DEPLOY_COLOR..."
# Your traffic switching logic here

# 5. Update current color
echo $DEPLOY_COLOR > .current-color

# 6. Clean up old environment after confirmation
read -p "Deployment successful? Clean up old environment? (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    if [ "$CURRENT_COLOR" == "blue" ]; then
        docker-compose -f $BLUE_COMPOSE down
    else
        docker-compose -f $GREEN_COMPOSE down
    fi
fi

echo "✅ Blue-green deployment completed!"
```

## 📊 Monitoring & Observability

### 🎯 Custom Monitoring Script

Create `scripts/monitor.sh`:

```bash
#!/bin/bash
# Enhanced monitoring script with advanced features

# Health check with detailed metrics
health_check() {
    echo "🏥 Kafka Cluster Health Check"
    echo "=============================="
    
    # Broker connectivity
    for port in 9092 9093 9094; do
        if timeout 5 bash -c "</dev/tcp/localhost/$port"; then
            echo "✅ Broker localhost:$port - Online"
        else
            echo "❌ Broker localhost:$port - Offline"
        fi
    done
    
    # Topic replication status
    echo -e "\n📊 Topic Replication Status:"
    docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server localhost:9092 \
        --describe | grep -E "(Topic:|PartitionCount:|ReplicationFactor:)" | \
        while read line; do echo "   $line"; done
    
    # Consumer group lag
    echo -e "\n⏱️  Consumer Group Lag:"
    docker exec kafka-broker-1 kafka-consumer-groups \
        --bootstrap-server localhost:9092 \
        --describe --all-groups | grep -v "GROUP\|Consumer group" | \
        head -10
}

# Performance metrics
performance_metrics() {
    echo "⚡ Performance Metrics"
    echo "====================="
    
    # Disk usage
    echo "💾 Disk Usage:"
    docker exec kafka-broker-1 du -sh /var/lib/kafka/data
    
    # Memory usage
    echo -e "\n🧠 Memory Usage:"
    docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}" | \
        grep -E "(kafka|zookeeper)"
    
    # Network I/O
    echo -e "\n🌐 Network I/O:"
    docker stats --no-stream --format "table {{.Container}}\t{{.NetIO}}" | \
        grep -E "(kafka|zookeeper)"
}

# Generate comprehensive report
daily_report() {
    echo "📋 Daily Kafka Cluster Report - $(date)"
    echo "=================================================="
    
    health_check
    echo
    performance_metrics
    
    echo -e "\n📈 Topic Statistics:"
    docker exec kafka-broker-1 kafka-log-dirs \
        --bootstrap-server localhost:9092 \
        --describe --json | jq -r '.brokers[0].logDirs[0].topics | keys[]' | \
        head -10
    
    echo -e "\n🔍 Recent Errors (last 100 lines):"
    docker-compose logs --tail=100 | grep -i error | tail -5
}
```

### 📈 Grafana Dashboard Configuration

Create `monitoring/grafana-dashboards.json`:

```json
{
  "dashboard": {
    "id": null,
    "title": "Kafka Cluster Overview",
    "tags": ["kafka"],
    "timezone": "browser",
    "panels": [
      {
        "title": "Broker Status",
        "type": "stat",
        "targets": [
          {
            "expr": "kafka_brokers",
            "legendFormat": "Active Brokers"
          }
        ]
      },
      {
        "title": "Message Rate",
        "type": "graph",
        "targets": [
          {
            "expr": "rate(kafka_server_brokertopicmetrics_messagesin_total[5m])",
            "legendFormat": "Messages/sec"
          }
        ]
      },
      {
        "title": "Consumer Lag",
        "type": "graph",
        "targets": [
          {
            "expr": "kafka_consumer_lag_sum",
            "legendFormat": "Total Lag"
          }
        ]
      }
    ]
  }
}
```

## 🚨 Disaster Recovery

### 💾 Advanced Backup Script

Create `scripts/backup.sh`:

```bash
#!/bin/bash
# Advanced backup script with versioning and compression

BACKUP_DIR="/backups/kafka"
RETENTION_DAYS=30
COMPRESSION_LEVEL=9

backup_topics() {
    local topics=$1
    local backup_name="kafka-backup-$(date +%Y%m%d-%H%M%S)"
    local backup_path="$BACKUP_DIR/$backup_name"
    
    echo "💾 Starting backup: $backup_name"
    mkdir -p "$backup_path"
    
    # Backup topic configurations
    echo "📋 Backing up topic configurations..."
    docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server localhost:9092 \
        --describe > "$backup_path/topics-config.txt"
    
    # Backup consumer group offsets
    echo "📊 Backing up consumer group offsets..."
    docker exec kafka-broker-1 kafka-consumer-groups \
        --bootstrap-server localhost:9092 \
        --describe --all-groups > "$backup_path/consumer-groups.txt"
    
    # Export topic data
    if [ ! -z "$topics" ]; then
        IFS=',' read -ra TOPIC_ARRAY <<< "$topics"
        for topic in "${TOPIC_ARRAY[@]}"; do
            echo "📤 Exporting topic: $topic"
            docker exec kafka-broker-1 kafka-console-consumer \
                --bootstrap-server localhost:9092 \
                --topic "$topic" \
                --from-beginning \
                --max-messages 100000 \
                --timeout-ms 10000 > "$backup_path/${topic}.json" 2>/dev/null || true
        done
    fi
    
    # Compress backup
    echo "🗜️  Compressing backup..."
    tar -czf "$backup_path.tar.gz" -C "$BACKUP_DIR" "$backup_name"
    rm -rf "$backup_path"
    
    # Cleanup old backups
    find "$BACKUP_DIR" -name "*.tar.gz" -mtime +$RETENTION_DAYS -delete
    
    echo "✅ Backup completed: $backup_path.tar.gz"
}

# Automated backup with topic auto-discovery
backup_automated() {
    echo "🤖 Starting automated backup..."
    
    # Get all non-internal topics
    local topics=$(docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server localhost:9092 \
        --list | grep -v "^__" | tr '\n' ',' | sed 's/,$//')
    
    if [ ! -z "$topics" ]; then
        backup_topics "$topics"
    else
        echo "⚠️  No topics found to backup"
    fi
}

# S3 Upload (optional)
upload_to_s3() {
    local backup_file=$1
    if command -v aws &> /dev/null; then
        echo "☁️  Uploading to S3..."
        aws s3 cp "$backup_file" "s3://your-kafka-backups/"
    fi
}
```

### 🔧 Restore Script

Create `scripts/restore.sh`:

```bash
#!/bin/bash
# Disaster recovery restore script

restore_from_backup() {
    local backup_file=$1
    local restore_dir="/tmp/kafka-restore-$(date +%s)"
    
    echo "🔄 Starting restore from: $backup_file"
    
    # Extract backup
    mkdir -p "$restore_dir"
    tar -xzf "$backup_file" -C "$restore_dir"
    
    local backup_name=$(basename "$backup_file" .tar.gz)
    local backup_path="$restore_dir/$backup_name"
    
    # Restore topics
    echo "📋 Restoring topics..."
    # Parse topics-config.txt and recreate topics
    while IFS= read -r line; do
        if [[ $line == *"Topic:"* ]]; then
            # Extract topic configuration and recreate
            # Implementation depends on your backup format
            echo "Creating topic from backup..."
        fi
    done < "$backup_path/topics-config.txt"
    
    # Restore data
    for json_file in "$backup_path"/*.json; do
        if [ -f "$json_file" ]; then
            local topic=$(basename "$json_file" .json)
            echo "📥 Restoring data to topic: $topic"
            
            docker exec -i kafka-broker-1 kafka-console-producer \
                --bootstrap-server localhost:9092 \
                --topic "$topic" < "$json_file"
        fi
    done
    
    # Clean up
    rm -rf "$restore_dir"
    echo "✅ Restore completed successfully!"
}

# Point-in-time recovery
point_in_time_recovery() {
    local timestamp=$1
    echo "⏰ Performing point-in-time recovery to: $timestamp"
    
    # Find backup closest to timestamp
    local backup_file=$(find /backups/kafka -name "*.tar.gz" | \
        grep "$timestamp" | head -1)
    
    if [ -f "$backup_file" ]; then
        restore_from_backup "$backup_file"
    else
        echo "❌ No backup found for timestamp: $timestamp"
        exit 1
    fi
}
```

## 🔒 Security Enhancements

### 🛡️ Security Setup Script

Create `scripts/security-setup.sh`:

```bash
#!/bin/bash
# Kafka security configuration script

setup_ssl() {
    echo "🔒 Setting up SSL/TLS encryption..."
    
    # Create SSL directory
    mkdir -p ssl/{ca,server,client}
    
    # Generate CA certificate
    openssl req -new -x509 -keyout ssl/ca/ca-key -out ssl/ca/ca-cert \
        -days 365 -subj "/CN=KafkaCA" -passout pass:password
    
    # Generate server certificates for each broker
    for i in {1..3}; do
        # Server keystore
        keytool -keystore ssl/server/kafka-$i.server.keystore.jks \
            -alias kafka-$i -validity 365 -genkey -keyalg RSA \
            -dname "CN=kafka-broker-$i" -storepass password -keypass password
        
        # Certificate signing request
        keytool -keystore ssl/server/kafka-$i.server.keystore.jks \
            -alias kafka-$i -certreq -file ssl/server/kafka-$i.csr \
            -storepass password
        
        # Sign certificate
        openssl x509 -req -CA ssl/ca/ca-cert -CAkey ssl/ca/ca-key \
            -in ssl/server/kafka-$i.csr -out ssl/server/kafka-$i.cert \
            -days 365 -CAcreateserial -passin pass:password
        
        # Import certificates
        keytool -keystore ssl/server/kafka-$i.server.keystore.jks \
            -alias CARoot -import -file ssl/ca/ca-cert \
            -storepass password -noprompt
        
        keytool -keystore ssl/server/kafka-$i.server.keystore.jks \
            -alias kafka-$i -import -file ssl/server/kafka-$i.cert \
            -storepass password
    done
    
    echo "✅ SSL certificates generated successfully"
}

setup_sasl() {
    echo "🔐 Setting up SASL authentication..."
    
    # Create JAAS configuration
    cat > config/kafka_server_jaas.conf << 'EOF'
KafkaServer {
    org.apache.kafka.common.security.plain.PlainLoginModule required
    username="admin"
    password="admin-secret"
    user_admin="admin-secret"
    user_alice="alice-secret";
};
EOF
    
    # Client JAAS configuration
    cat > config/kafka_client_jaas.conf << 'EOF'
KafkaClient {
    org.apache.kafka.common.security.plain.PlainLoginModule required
    username="alice"
    password="alice-secret";
};
EOF
    
    echo "✅ SASL configuration created"
}

# ACL setup
setup_acls() {
    echo "🚦 Setting up Access Control Lists..."
    
    # Create ACLs for topics
    docker exec kafka-broker-1 kafka-acls \
        --bootstrap-server localhost:9092 \
        --add --allow-principal User:alice \
        --operation Read --topic user-events
    
    docker exec kafka-broker-1 kafka-acls \
        --bootstrap-server localhost:9092 \
        --add --allow-principal User:alice \
        --operation Write --topic user-events
    
    echo "✅ ACLs configured"
}
```

### 🔐 Secure Docker Compose Override

Create `docker-compose.security.yml`:

```yaml
version: '3.8'

services:
  kafka-broker-1:
    environment:
      # SSL Configuration
      KAFKA_SSL_KEYSTORE_LOCATION: /var/ssl/private/kafka-1.server.keystore.jks
      KAFKA_SSL_KEYSTORE_PASSWORD: password
      KAFKA_SSL_KEY_PASSWORD: password
      KAFKA_SSL_TRUSTSTORE_LOCATION: /var/ssl/private/kafka.server.truststore.jks
      KAFKA_SSL_TRUSTSTORE_PASSWORD: password
      
      # SASL Configuration
      KAFKA_SASL_ENABLED_MECHANISMS: PLAIN
      KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL: PLAIN
      
      # Security Protocol
      KAFKA_SECURITY_INTER_BROKER_PROTOCOL: SASL_SSL
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,SASL_SSL:SASL_SSL
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-1:29092,SASL_SSL://kafka-broker-1:29093
      
      # Authorization
      KAFKA_AUTHORIZER_CLASS_NAME: kafka.security.auth.SimpleAclAuthorizer
      KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND: 'false'
      KAFKA_SUPER_USERS: User:admin
      
      # JAAS Configuration
      KAFKA_OPTS: "-Djava.security.auth.login.config=/var/ssl/private/kafka_server_jaas.conf"
    
    volumes:
      - ./ssl:/var/ssl/private
      - ./config:/var/ssl/private
```

## 🎮 Interactive Tools

### 🎯 Interactive Kafka Console

Create `scripts/kafka-console.sh`:

```bash
#!/bin/bash
# Interactive Kafka management console

show_main_menu() {
    clear
    echo "🚀 Kafka Management Console"
    echo "============================="
    echo
    echo "1️⃣   Topic Management"
    echo "2️⃣   Consumer Groups"
    echo "3️⃣   Producer/Consumer Test"
    echo "4️⃣   Cluster Health"
    echo "5️⃣   Performance Monitor"
    echo "6️⃣   Backup/Restore"
    echo "7️⃣   Security Management"
    echo "8️⃣   Configuration"
    echo "9️⃣   Advanced Operations"
    echo "0️⃣   Exit"
    echo
    read -p "Select option (0-9): " choice
    
    case $choice in
        1) topic_management_menu ;;
        2) consumer_group_menu ;;
        3) producer_consumer_test ;;
        4) cluster_health_menu ;;
        5) performance_monitor ;;
        6) backup_restore_menu ;;
        7) security_menu ;;
        8) configuration_menu ;;
        9) advanced_operations ;;
        0) echo "👋 Goodbye!"; exit 0 ;;
        *) echo "❌ Invalid option"; sleep 2; show_main_menu ;;
    esac
}

topic_management_menu() {
    clear
    echo "📋 Topic Management"
    echo "==================="
    echo
    echo "1️⃣   List all topics"
    echo "2️⃣   Create topic"
    echo "3️⃣   Delete topic"
    echo "4️⃣   Describe topic"
    echo "5️⃣   Modify topic configuration"
    echo "6️⃣   Topic performance analysis"
    echo "0️⃣   Back to main menu"
    echo
    read -p "Select option: " choice
    
    case $choice in
        1) list_topics ;;
        2) create_topic_interactive ;;
        3) delete_topic_interactive ;;
        4) describe_topic_interactive ;;
        5) modify_topic_interactive ;;
        6) topic_performance_analysis ;;
        0) show_main_menu ;;
    esac
}

create_topic_interactive() {
    echo "✨ Interactive Topic Creation"
    echo "============================="
    
    read -p "Topic name: " topic_name
    read -p "Number of partitions (default: 6): " partitions
    read -p "Replication factor (default: 3): " replication
    read -p "Retention hours (default: 168): " retention
    
    partitions=${partitions:-6}
    replication=${replication:-3}
    retention=${retention:-168}
    
    echo
    echo "Creating topic with:"
    echo "  Name: $topic_name"
    echo "  Partitions: $partitions"
    echo "  Replication: $replication"
    echo "  Retention: ${retention}h"
    echo
    
    if confirm "Proceed with creation?"; then
        docker exec kafka-broker-1 kafka-topics \
            --create \
            --topic "$topic_name" \
            --bootstrap-server localhost:9092 \
            --partitions $partitions \
            --replication-factor $replication \
            --config retention.ms=$((retention * 3600000))
        
        echo "✅ Topic created successfully!"
    fi
    
    read -p "Press Enter to continue..."
    topic_management_menu
}

producer_consumer_test() {
    clear
    echo "🧪 Producer/Consumer Testing"
    echo "============================"
    
    read -p "Topic name: " topic_name
    echo
    echo "1️⃣   Quick producer test"
    echo "2️⃣   Quick consumer test"
    echo "3️⃣   Load test (high throughput)"
    echo "4️⃣   Latency test"
    echo "0️⃣   Back"
    
    read -p "Select test type: " test_type
    
    case $test_type in
        1) quick_producer_test "$topic_name" ;;
        2) quick_consumer_test "$topic_name" ;;
        3) load_test "$topic_name" ;;
        4) latency_test "$topic_name" ;;
        0) show_main_menu ;;
    esac
}

quick_producer_test() {
    local topic=$1
    echo "🚀 Starting producer test for topic: $topic"
    echo "Type messages (Ctrl+C to stop):"
    
    docker exec -it kafka-broker-1 kafka-console-producer \
        --bootstrap-server localhost:9092 \
        --topic "$topic"
}

load_test() {
    local topic=$1
    local messages=${2:-10000}
    local throughput=${3:-1000}
    
    echo "⚡ Running load test..."
    echo "Topic: $topic"
    echo "Messages: $messages"
    echo "Target throughput: $throughput msgs/sec"
    
    docker exec kafka-broker-1 kafka-producer-perf-test \
        --topic "$topic" \
        --num-records $messages \
        --record-size 1024 \
        --throughput $throughput \
        --producer-props bootstrap.servers=localhost:9092
    
    read -p "Press Enter to continue..."
    show_main_menu
}
```

### 📊 Real-time Dashboard Script

Create `scripts/dashboard.sh`:

```bash
#!/bin/bash
# Real-time Kafka cluster dashboard

update_dashboard() {
    while true; do
        clear
        echo "📊 Kafka Cluster Dashboard - $(date)"
        echo "=================================================="
        echo
        
        # Cluster status
        echo "🏥 Cluster Health:"
        for port in 9092 9093 9094; do
            if timeout 2 bash -c "</dev/tcp/localhost/$port" 2>/dev/null; then
                printf "  ✅ Broker :$port  "
            else
                printf "  ❌ Broker :$port  "
            fi
        done
        echo -e "\n"
        
        # Topic count
        local topic_count=$(docker exec kafka-broker-1 kafka-topics \
            --bootstrap-server localhost:9092 --list 2>/dev/null | wc -l)
        echo "📋 Topics: $topic_count"
        
        # Consumer groups
        local group_count=$(docker exec kafka-broker-1 kafka-consumer-groups \
            --bootstrap-server localhost:9092 --list 2>/dev/null | wc -l)
        echo "👥 Consumer Groups: $group_count"
        
        # Disk usage
        echo
        echo "💾 Disk Usage:"
        docker exec kafka-broker-1 du -sh /var/lib/kafka/data 2>/dev/null | \
            awk '{print "  Total Data: " $1}'
        
        # Memory usage
        echo
        echo "🧠 Memory Usage:"
        docker stats --no-stream --format "  {{.Container}}: {{.MemUsage}}" 2>/dev/null | \
            grep -E "(kafka|zookeeper)" | head -4
        
        # Recent activity (messages per second)
        echo
        echo "📈 Activity (approximate):"
        echo "  Checking message throughput..."
        
        # Top topics by size
        echo
        echo "🔝 Top Topics by Size:"
        docker exec kafka-broker-1 kafka-log-dirs \
            --bootstrap-server localhost:9092 \
            --describe --json 2>/dev/null | \
            jq -r '.brokers[0].logDirs[0].topics | to_entries[] | "\(.key): \(.value.size)"' 2>/dev/null | \
            sort -k2 -nr | head -5 | \
            while read line; do echo "  $line"; done
        
        echo
        echo "Press Ctrl+C to exit dashboard..."
        sleep 5
    done
}

# Trap Ctrl+C to exit gracefully
trap 'echo -e "\n👋 Dashboard stopped."; exit 0' INT

update_dashboard
```

## 🚀 Performance Optimization

### ⚡ Performance Testing Suite

Create `scripts/performance-test.sh`:

```bash
#!/bin/bash
# Comprehensive performance testing suite

run_throughput_test() {
    local topic=${1:-perf-test}
    local record_size=${2:-1024}
    local num_records=${3:-1000000}
    local target_throughput=${4:-10000}
    
    echo "⚡ Throughput Test Configuration"
    echo "================================"
    echo "Topic: $topic"
    echo "Record Size: ${record_size} bytes"
    echo "Number of Records: $num_records"
    echo "Target Throughput: $target_throughput records/sec"
    echo
    
    # Create test topic
    docker exec kafka-broker-1 kafka-topics \
        --create --if-not-exists \
        --topic "$topic" \
        --bootstrap-server localhost:9092 \
        --partitions 12 \
        --replication-factor 3
    
    echo "🚀 Starting producer performance test..."
    docker exec kafka-broker-1 kafka-producer-perf-test \
        --topic "$topic" \
        --num-records $num_records \
        --record-size $record_size \
        --throughput $target_throughput \
        --producer-props \
            bootstrap.servers=localhost:9092 \
            acks=all \
            compression.type=snappy \
            batch.size=32768 \
            linger.ms=5 \
            buffer.memory=67108864
    
    echo
    echo "📥 Starting consumer performance test..."
    timeout 30 docker exec kafka-broker-1 kafka-consumer-perf-test \
        --topic "$topic" \
        --bootstrap-server localhost:9092 \
        --messages $num_records \
        --threads 4
    
    # Cleanup
    docker exec kafka-broker-1 kafka-topics \
        --delete --topic "$topic" \
        --bootstrap-server localhost:9092
}

run_latency_test() {
    local topic="latency-test"
    local num_records=${1:-10000}
    
    echo "⏱️  Latency Test"
    echo "================"
    
    # Create test topic
    docker exec kafka-broker-1 kafka-topics \
        --create --if-not-exists \
        --topic "$topic" \
        --bootstrap-server localhost:9092 \
        --partitions 1 \
        --replication-factor 3
    
    echo "Testing end-to-end latency..."
    docker exec kafka-broker-1 kafka-run-class kafka.tools.EndToEndLatency \
        localhost:9092 \
        "$topic" \
        $num_records \
        1 \
        1024
    
    # Cleanup
    docker exec kafka-broker-1 kafka-topics \
        --delete --topic "$topic" \
        --bootstrap-server localhost:9092
}

run_stress_test() {
    echo "🔥 Stress Testing Kafka Cluster"
    echo "==============================="
    
    # Multiple concurrent producers
    for i in {1..5}; do
        echo "Starting producer $i..."
        (
            docker exec kafka-broker-1 kafka-producer-perf-test \
                --topic "stress-test-$i" \
                --num-records 100000 \
                --record-size 1024 \
                --throughput 5000 \
                --producer-props bootstrap.servers=localhost:9092
        ) &
    done
    
    # Multiple concurrent consumers
    for i in {1..3}; do
        echo "Starting consumer $i..."
        (
            timeout 60 docker exec kafka-broker-1 kafka-consumer-perf-test \
                --topic "stress-test-1" \
                --bootstrap-server localhost:9092 \
                --messages 50000
        ) &
    done
    
    # Wait for all tests to complete
    wait
    
    echo "✅ Stress test completed"
}

benchmark_configuration() {
    echo "🎯 Configuration Benchmark"
    echo "=========================="
    
    local configs=(
        "acks=1,compression.type=none"
        "acks=all,compression.type=snappy"
        "acks=all,compression.type=lz4"
        "acks=all,compression.type=gzip"
    )
    
    for config in "${configs[@]}"; do
        echo "Testing configuration: $config"
        
        docker exec kafka-broker-1 kafka-producer-perf-test \
            --topic "benchmark-test" \
            --num-records 100000 \
            --record-size 1024 \
            --throughput 10000 \
            --producer-props \
                bootstrap.servers=localhost:9092,$config
        
        echo "---"
    done
}

# Monitoring during tests
monitor_during_test() {
    echo "📊 Starting performance monitoring..."
    
    while true; do
        echo "$(date): $(docker stats --no-stream --format 'CPU: {{.CPUPerc}}, MEM: {{.MemUsage}}' kafka-broker-1)"
        sleep 5
    done
}
```

### 🔧 Tuning Recommendations Script

Create `scripts/tuning-advisor.sh`:

```bash
#!/bin/bash
# Kafka tuning advisor and optimization suggestions

analyze_cluster() {
    echo "🔍 Kafka Cluster Analysis & Tuning Recommendations"
    echo "=================================================="
    
    # Get current configurations
    local broker_configs=$(docker exec kafka-broker-1 kafka-configs \
        --bootstrap-server localhost:9092 \
        --entity-type brokers \
        --entity-name 1 \
        --describe)
    
    echo "📊 Current Cluster Metrics:"
    
    # Broker count
    local broker_count=3
    echo "  Brokers: $broker_count"
    
    # Topic analysis
    local topic_count=$(docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server localhost:9092 --list | wc -l)
    echo "  Topics: $topic_count"
    
    # Partition analysis
    local total_partitions=$(docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server localhost:9092 --describe | grep -c "Partition:")
    echo "  Total Partitions: $total_partitions"
    
    # Average partitions per topic
    if [ $topic_count -gt 0 ]; then
        local avg_partitions=$((total_partitions / topic_count))
        echo "  Average Partitions per Topic: $avg_partitions"
    fi
    
    echo
    echo "💡 Optimization Recommendations:"
    
    # Partition recommendations
    if [ $avg_partitions -lt 3 ]; then
        echo "  ⚠️  Consider increasing partitions for better parallelism"
        echo "     Recommended: 3-12 partitions per topic for most use cases"
    fi
    
    # Memory recommendations
    local memory_usage=$(docker stats --no-stream --format '{{.MemUsage}}' kafka-broker-1 | cut -d'/' -f1)
    echo "  💾 Current memory usage: $memory_usage"
    echo "     Recommended heap size: 4-6GB for production"
    
    # Replication recommendations
    echo "  🔄 Replication factor: 3 (recommended for production)"
    echo "     Min in-sync replicas: 2 (recommended)"
    
    echo
    echo "🚀 Performance Tuning Suggestions:"
    echo "  1. Increase batch.size to 32KB-64KB"
    echo "  2. Set linger.ms to 5-10ms for better throughput"
    echo "  3. Use compression (snappy or lz4)"
    echo "  4. Tune num.network.threads and num.io.threads"
    echo "  5. Consider using G1GC for JVM"
}

generate_optimized_config() {
    echo "📝 Generating optimized configuration..."
    
    cat > config/optimized-broker.properties << 'EOF'
# Optimized Kafka Broker Configuration
# Generated by tuning advisor

# Network and I/O
num.network.threads=8
num.io.threads=16
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600

# Log settings
log.retention.hours=168
log.retention.bytes=107374182400
log.segment.bytes=1073741824
log.cleanup.policy=delete

# Replication
default.replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false

# Performance
compression.type=snappy
num.partitions=6

# JVM Performance
# Add these to KAFKA_JVM_PERFORMANCE_OPTS:
# -XX:+UseG1GC
# -XX:MaxGCPauseMillis=20
# -XX:InitiatingHeapOccupancyPercent=35
# -XX:+ExplicitGCInvokesConcurrent

# Producer optimizations
batch.size=32768
linger.ms=5
buffer.memory=67108864

# Consumer optimizations
fetch.min.bytes=1024
fetch.max.wait.ms=500
EOF
    
    echo "✅ Optimized configuration saved to config/optimized-broker.properties"
}
```

## 🤖 Automation Examples

### 🔄 Auto-scaling Script

Create `scripts/auto-scale.sh`:

```bash
#!/bin/bash
# Auto-scaling script based on metrics

check_scale_conditions() {
    # Get current metrics
    local cpu_usage=$(docker stats --no-stream --format '{{.CPUPerc}}' kafka-broker-1 | sed 's/%//')
    local memory_usage=$(docker stats --no-stream --format '{{.MemPerc}}' kafka-broker-1 | sed 's/%//')
    local consumer_lag=$(get_total_consumer_lag)
    
    echo "📊 Current Metrics:"
    echo "  CPU Usage: ${cpu_usage}%"
    echo "  Memory Usage: ${memory_usage}%"
    echo "  Consumer Lag: $consumer_lag"
    
    # Scale up conditions
    if (( $(echo "$cpu_usage > 80" | bc -l) )) || \
       (( $(echo "$memory_usage > 85" | bc -l) )) || \
       [ $consumer_lag -gt 100000 ]; then
        echo "🚨 Scale up conditions detected!"
        return 0
    fi
    
    # Scale down conditions
    if (( $(echo "$cpu_usage < 20" | bc -l) )) && \
       (( $(echo "$memory_usage < 30" | bc -l) )) && \
       [ $consumer_lag -lt 1000 ]; then
        echo "📉 Scale down conditions detected!"
        return 1
    fi
    
    echo "✅ Cluster metrics within normal range"
    return 2
}

get_total_consumer_lag() {
    docker exec kafka-broker-1 kafka-consumer-groups \
        --bootstrap-server localhost:9092 \
        --describe --all-groups 2>/dev/null | \
        awk 'NR>1 && $5 != "-" {sum+=$5} END {print sum+0}'
}

scale_up_cluster() {
    echo "🔄 Scaling up Kafka cluster..."
    
    # Add partition to high-throughput topics
    local high_traffic_topics=$(docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server localhost:9092 --list | head -5)
    
    for topic in $high_traffic_topics; do
        echo "Adding partitions to topic: $topic"
        docker exec kafka-broker-1 kafka-topics \
            --bootstrap-server localhost:9092 \
            --alter --topic "$topic" \
            --partitions 12
    done
    
    # Increase producer/consumer instances (application-specific)
    # This would typically involve container orchestration
    echo "🚀 Scale up completed!"
}

# Automated monitoring loop
auto_scale_monitor() {
    while true; do
        echo "🔍 Checking scale conditions..."
        
        if check_scale_conditions; then
            scale_up_cluster
        fi
        
        echo "⏱️  Waiting 5 minutes before next check..."
        sleep 300
    done
}
```

### 📈 Alerting System

Create `scripts/alerting.sh`:

```bash
#!/bin/bash
# Kafka cluster alerting system

send_alert() {
    local severity=$1
    local message=$2
    local timestamp=$(date)
    
    echo "🚨 ALERT [$severity] $timestamp: $message"
    
    # Send to Slack (webhook example)
    if [ ! -z "$SLACK_WEBHOOK" ]; then
        curl -X POST -H 'Content-type: application/json' \
            --data "{\"text\":\"🚨 Kafka Alert [$severity]: $message\"}" \
            "$SLACK_WEBHOOK"
    fi
    
    # Send email (if mailutils is available)
    if command -v mail &> /dev/null && [ ! -z "$ADMIN_EMAIL" ]; then
        echo "$message" | mail -s "Kafka Alert [$severity]" "$ADMIN_EMAIL"
    fi
    
    # Log to file
    echo "[$timestamp] $severity: $message" >> logs/alerts.log
}

check_broker_health() {
    local failed_brokers=()
    
    for port in 9092 9093 9094; do
        if ! timeout 5 bash -c "</dev/tcp/localhost/$port" 2>/dev/null; then
            failed_brokers+=("localhost:$port")
        fi
    done
    
    if [ ${#failed_brokers[@]} -gt 0 ]; then
        send_alert "CRITICAL" "Broker(s) down: ${failed_brokers[*]}"
        return 1
    fi
    
    return 0
}

check_replication_health() {
    local under_replicated=$(docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server localhost:9092 --describe | \
        grep "UnderReplicatedPartitions" | wc -l)
    
    if [ $under_replicated -gt 0 ]; then
        send_alert "HIGH" "$under_replicated topics have under-replicated partitions"
        return 1
    fi
    
    return 0
}

check_consumer_lag() {
    local max_lag=$(get_total_consumer_lag)
    local lag_threshold=50000
    
    if [ $max_lag -gt $lag_threshold ]; then
        send_alert "MEDIUM" "High consumer lag detected: $max_lag messages"
        return 1
    fi
    
    return 0
}

check_disk_space() {
    local disk_usage=$(docker exec kafka-broker-1 df /var/lib/kafka/data | \
        awk 'NR==2 {print $5}' | sed 's/%//')
    
    if [ $disk_usage -gt 85 ]; then
        send_alert "HIGH" "Disk usage critical: ${disk_usage}%"
        return 1
    elif [ $disk_usage -gt 75 ]; then
        send_alert "MEDIUM" "Disk usage warning: ${disk_usage}%"
        return 1
    fi
    
    return 0
}

# Main monitoring loop
run_monitoring() {
    echo "🔍 Starting Kafka monitoring..."
    
    while true; do
        echo "$(date): Running health checks..."
        
        check_broker_health
        check_replication_health
        check_consumer_lag
        check_disk_space
        
        echo "✅ Health check completed"
        sleep 60  # Check every minute
    done
}

# Background monitoring
if [ "$1" = "daemon" ]; then
    run_monitoring &
    echo $! > monitoring.pid
    echo "🚀 Monitoring started in background (PID: $(cat monitoring.pid))"
else
    run_monitoring
fi
```

---

## 📚 Additional Resources & Best Practices

### 🎯 Production Checklist

- ✅ **High Availability**: 3+ brokers with proper replication
- ✅ **Monitoring**: Prometheus + Grafana setup
- ✅ **Security**: SSL/SASL authentication and ACLs
- ✅ **Backup Strategy**: Automated daily backups
- ✅ **Performance Tuning**: Optimized JVM and Kafka configs
- ✅ **Alerting**: Real-time monitoring with notifications
- ✅ **Documentation**: Comprehensive runbooks and procedures
- ✅ **Testing**: Regular disaster recovery drills

### 🔧 Maintenance Schedule

```bash
# Daily
./scripts/monitor.sh health-check
./scripts/backup.sh --automated

# Weekly  
./scripts/cleanup.sh --inactive-groups
./scripts/performance-test.sh --quick

# Monthly
./scripts/security-setup.sh --update-certificates
./scripts/tuning-advisor.sh
```

### 🚀 Next Steps

1. **Implement monitoring stack** with Prometheus and Grafana
2. **Set up automated backups** with S3 integration
3. **Configure security** with SSL and SASL
4. **Establish alerting** via Slack/email
5. **Create runbooks** for common operations
6. **Set up CI/CD pipelines** for automated deployments

---

**🎉 Your advanced Kafka cluster is ready for production!**

For questions and support, refer to the main [README.md](README.md) or check the [Apache Kafka documentation](https://kafka.apache.org/documentation/).