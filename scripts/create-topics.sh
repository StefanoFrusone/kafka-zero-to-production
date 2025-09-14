#!/bin/bash

# 🔧 Kafka Topics Creation Script
# This script creates commonly used topics for your Kafka cluster

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
BOOTSTRAP_SERVERS="localhost:9092,localhost:9093,localhost:9094"
DEFAULT_PARTITIONS=6
DEFAULT_REPLICATION_FACTOR=3
KAFKA_CONTAINER="kafka-broker-1"

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

# Function to check if Kafka cluster is ready
check_cluster_health() {
    print_status "Checking Kafka cluster health..."
    
    if ! docker exec $KAFKA_CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP_SERVERS --list >/dev/null 2>&1; then
        print_error "Kafka cluster is not ready or not accessible!"
        print_error "Please ensure the cluster is running with: docker-compose up -d"
        exit 1
    fi
    
    print_success "Kafka cluster is healthy and accessible!"
}

# Function to create a topic
create_topic() {
    local topic_name=$1
    local partitions=${2:-$DEFAULT_PARTITIONS}
    local replication_factor=${3:-$DEFAULT_REPLICATION_FACTOR}
    local description=$4
    
    print_status "Creating topic: $topic_name"
    
    if docker exec $KAFKA_CONTAINER kafka-topics \
        --create \
        --topic "$topic_name" \
        --bootstrap-server $BOOTSTRAP_SERVERS \
        --partitions $partitions \
        --replication-factor $replication_factor \
        --if-not-exists >/dev/null 2>&1; then
        
        print_success "✅ Topic '$topic_name' created successfully!"
        if [ ! -z "$description" ]; then
            echo "    📝 Description: $description"
        fi
        echo "    📊 Partitions: $partitions | Replication: $replication_factor"
    else
        print_warning "⚠️  Topic '$topic_name' might already exist or failed to create"
    fi
    echo
}

# Function to create topics from config file
create_topics_from_config() {
    local config_file="topics-config.txt"
    
    if [ -f "$config_file" ]; then
        print_status "Found topics configuration file: $config_file"
        print_status "Creating topics from configuration..."
        echo
        
        while IFS='|' read -r topic_name partitions replication description; do
            # Skip empty lines and comments
            if [[ -z "$topic_name" || "$topic_name" =~ ^#.* ]]; then
                continue
            fi
            
            create_topic "$topic_name" "$partitions" "$replication" "$description"
        done < "$config_file"
    else
        print_warning "No topics-config.txt file found. Creating default topics..."
        create_default_topics
    fi
}

# Function to create default topics
create_default_topics() {
    echo
    print_status "========================================="
    print_status "Creating Default Kafka Topics"
    print_status "========================================="
    echo
    
    # Application topics
    create_topic "user-events" 12 3 "User activity tracking events"
    create_topic "orders" 6 3 "E-commerce order processing"
    create_topic "payments" 6 3 "Payment transaction events"
    create_topic "notifications" 3 3 "System notifications"
    create_topic "audit-logs" 12 3 "System audit and compliance logs"
    
    # Data pipeline topics
    create_topic "raw-data" 24 3 "Raw data ingestion"
    create_topic "processed-data" 12 3 "Processed and enriched data"
    create_topic "analytics-events" 6 3 "Analytics and metrics events"
    
    # Microservices topics
    create_topic "inventory-updates" 6 3 "Product inventory changes"
    create_topic "user-profile-updates" 3 3 "User profile modification events"
    create_topic "email-queue" 3 3 "Email sending queue"
    
    # Dead letter and retry topics
    create_topic "dead-letter-queue" 3 3 "Failed message processing"
    create_topic "retry-queue" 3 3 "Message retry mechanism"
    
    # Development and testing
    create_topic "dev-testing" 3 2 "Development and testing purposes"
    create_topic "load-testing" 6 2 "Performance load testing"
}

# Function to list all topics
list_topics() {
    echo
    print_status "========================================="
    print_status "Current Kafka Topics"
    print_status "========================================="
    
    docker exec $KAFKA_CONTAINER kafka-topics \
        --bootstrap-server $BOOTSTRAP_SERVERS \
        --list | sort
    
    echo
    print_status "For detailed topic information, run:"
    print_status "docker exec $KAFKA_CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP_SERVERS --describe"
}

# Function to create sample config file
create_sample_config() {
    local config_file="topics-config.txt"
    
    if [ -f "$config_file" ]; then
        print_warning "Configuration file already exists: $config_file"
        read -p "Do you want to overwrite it? (y/N): " -n 1 -r
        echo
        if [[ ! $REPLY =~ ^[Yy]$ ]]; then
            print_status "Keeping existing configuration file."
            return
        fi
    fi
    
    cat > "$config_file" << 'EOF'
# Kafka Topics Configuration File
# Format: topic_name|partitions|replication_factor|description
# Lines starting with # are comments and will be ignored

# Application Events
user-events|12|3|User activity tracking events
orders|6|3|E-commerce order processing
payments|6|3|Payment transaction events
notifications|3|3|System notifications
audit-logs|12|3|System audit and compliance logs

# Data Pipeline
raw-data|24|3|Raw data ingestion
processed-data|12|3|Processed and enriched data
analytics-events|6|3|Analytics and metrics events

# Microservices Communication
inventory-updates|6|3|Product inventory changes
user-profile-updates|3|3|User profile modification events
email-queue|3|3|Email sending queue

# Error Handling
dead-letter-queue|3|3|Failed message processing
retry-queue|3|3|Message retry mechanism

# Development
dev-testing|3|2|Development and testing purposes
load-testing|6|2|Performance load testing
EOF
    
    print_success "Sample configuration file created: $config_file"
    print_status "Edit this file to customize your topics, then run the script again."
}

# Function to show help
show_help() {
    echo
    echo "🔧 Kafka Topics Creation Script"
    echo "================================"
    echo
    echo "Usage: $0 [OPTIONS] [COMMAND]"
    echo
    echo "Commands:"
    echo "  create-default    Create default set of topics (default)"
    echo "  create-config     Create topics from topics-config.txt file"
    echo "  sample-config     Generate a sample topics-config.txt file"
    echo "  list             List all existing topics"
    echo "  help             Show this help message"
    echo
    echo "Options:"
    echo "  -p, --partitions NUM        Default number of partitions (default: $DEFAULT_PARTITIONS)"
    echo "  -r, --replication NUM       Default replication factor (default: $DEFAULT_REPLICATION_FACTOR)"
    echo "  -b, --bootstrap SERVERS     Bootstrap servers (default: $BOOTSTRAP_SERVERS)"
    echo "  -c, --container NAME        Kafka container name (default: $KAFKA_CONTAINER)"
    echo
    echo "Examples:"
    echo "  $0                          # Create default topics"
    echo "  $0 create-config            # Create topics from config file"
    echo "  $0 sample-config            # Generate sample configuration"
    echo "  $0 list                     # List existing topics"
    echo "  $0 -p 12 -r 3 create-default # Create with custom defaults"
    echo
    echo "Configuration File Format (topics-config.txt):"
    echo "  topic_name|partitions|replication_factor|description"
    echo
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -p|--partitions)
            DEFAULT_PARTITIONS="$2"
            shift 2
            ;;
        -r|--replication)
            DEFAULT_REPLICATION_FACTOR="$2"
            shift 2
            ;;
        -b|--bootstrap)
            BOOTSTRAP_SERVERS="$2"
            shift 2
            ;;
        -c|--container)
            KAFKA_CONTAINER="$2"
            shift 2
            ;;
        create-default)
            COMMAND="create-default"
            shift
            ;;
        create-config)
            COMMAND="create-config"
            shift
            ;;
        sample-config)
            COMMAND="sample-config"
            shift
            ;;
        list)
            COMMAND="list"
            shift
            ;;
        help)
            COMMAND="help"
            shift
            ;;
        *)
            print_error "Unknown option: $1"
            show_help
            exit 1
            ;;
    esac
done

# Set default command if none specified
COMMAND=${COMMAND:-create-default}

# Main script execution
main() {
    echo
    echo "🚀 Kafka Topics Management Script"
    echo "=================================="
    echo "📡 Bootstrap Servers: $BOOTSTRAP_SERVERS"
    echo "🐳 Container: $KAFKA_CONTAINER"
    echo "📊 Default Partitions: $DEFAULT_PARTITIONS"
    echo "🔄 Default Replication: $DEFAULT_REPLICATION_FACTOR"
    echo
    
    case $COMMAND in
        create-default)
            check_cluster_health
            create_default_topics
            list_topics
            ;;
        create-config)
            check_cluster_health
            create_topics_from_config
            list_topics
            ;;
        sample-config)
            create_sample_config
            ;;
        list)
            check_cluster_health
            list_topics
            ;;
        help)
            show_help
            ;;
    esac
    
    if [[ "$COMMAND" != "help" && "$COMMAND" != "sample-config" ]]; then
        echo
        print_success "🎉 Script execution completed!"
        print_status "You can now use these topics in your applications."
        print_status "Connect using bootstrap servers: $BOOTSTRAP_SERVERS"
    fi
}

# Execute main function
main