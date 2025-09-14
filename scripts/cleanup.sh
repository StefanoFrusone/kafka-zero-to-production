#!/bin/bash

# 🧹 Kafka Cluster Cleanup Script
# This script helps you clean up Kafka cluster resources and data

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
NC='\033[0m' # No Color

# Configuration
BOOTSTRAP_SERVERS="localhost:9092,localhost:9093,localhost:9094"
KAFKA_CONTAINER="kafka-broker-1"
COMPOSE_FILE="docker-compose.yml"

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

print_question() {
    echo -e "${PURPLE}[QUESTION]${NC} $1"
}

# Function to ask for confirmation
confirm() {
    local message="$1"
    local default_answer="$2"
    
    if [ "$default_answer" = "y" ]; then
        prompt="${message} (Y/n): "
        default="Y"
    else
        prompt="${message} (y/N): "
        default="N"
    fi
    
    read -p "$(echo -e "${PURPLE}[CONFIRM]${NC} $prompt")" -n 1 -r
    echo
    
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        return 0
    elif [[ $REPLY =~ ^[Nn]$ ]]; then
        return 1
    else
        [[ "$default_answer" = "y" ]] && return 0 || return 1
    fi
}

# Function to check if Docker Compose is running
check_compose_status() {
    if docker-compose ps >/dev/null 2>&1; then
        return 0
    else
        return 1
    fi
}

# Function to stop Kafka cluster
stop_cluster() {
    print_status "Stopping Kafka cluster..."
    
    if check_compose_status; then
        if docker-compose down; then
            print_success "✅ Kafka cluster stopped successfully!"
        else
            print_error "❌ Failed to stop Kafka cluster"
            return 1
        fi
    else
        print_warning "⚠️  Kafka cluster is not running or not managed by docker-compose"
    fi
}

# Function to remove Docker volumes
remove_volumes() {
    print_status "Removing Docker volumes..."
    
    # Get volume names from docker-compose file
    local volumes=$(docker volume ls -q | grep -E "(zookeeper|kafka).*data|logs")
    
    if [ -z "$volumes" ]; then
        print_warning "⚠️  No Kafka/ZooKeeper volumes found"
        return 0
    fi
    
    print_warning "🗑️  Found volumes:"
    echo "$volumes" | while read volume; do
        echo "    - $volume"
    done
    echo
    
    if confirm "Remove all Kafka/ZooKeeper data volumes? This will DELETE ALL DATA!" "n"; then
        echo "$volumes" | while read volume; do
            if docker volume rm "$volume" 2>/dev/null; then
                print_success "✅ Removed volume: $volume"
            else
                print_warning "⚠️  Volume might be in use or already removed: $volume"
            fi
        done
        
        # Also try to remove with docker-compose
        if [ -f "$COMPOSE_FILE" ]; then
            docker-compose down -v >/dev/null 2>&1 || true
        fi
        
        print_success "🎉 All volumes cleanup completed!"
    else
        print_status "👍 Volumes preserved."
    fi
}

# Function to remove Docker containers
remove_containers() {
    print_status "Removing Kafka containers..."
    
    local containers=$(docker ps -a --format "{{.Names}}" | grep -E "(kafka|zookeeper)")
    
    if [ -z "$containers" ]; then
        print_warning "⚠️  No Kafka/ZooKeeper containers found"
        return 0
    fi
    
    print_warning "🗑️  Found containers:"
    echo "$containers" | while read container; do
        echo "    - $container"
    done
    echo
    
    if confirm "Remove all Kafka/ZooKeeper containers?" "y"; then
        echo "$containers" | while read container; do
            if docker rm -f "$container" 2>/dev/null; then
                print_success "✅ Removed container: $container"
            else
                print_warning "⚠️  Container might be already removed: $container"
            fi
        done
        print_success "🎉 All containers removed!"
    else
        print_status "👍 Containers preserved."
    fi
}

# Function to remove Docker images
remove_images() {
    print_status "Removing Kafka Docker images..."
    
    local images=$(docker images --format "{{.Repository}}:{{.Tag}}" | grep -E "(kafka|zookeeper)")
    
    if [ -z "$images" ]; then
        print_warning "⚠️  No Kafka/ZooKeeper images found"
        return 0
    fi
    
    print_warning "🗑️  Found images:"
    echo "$images" | while read image; do
        echo "    - $image"
    done
    echo
    
    if confirm "Remove all Kafka/ZooKeeper images?" "n"; then
        echo "$images" | while read image; do
            if docker rmi "$image" 2>/dev/null; then
                print_success "✅ Removed image: $image"
            else
                print_warning "⚠️  Image might be in use or already removed: $image"
            fi
        done
        print_success "🎉 All images removed!"
    else
        print_status "👍 Images preserved."
    fi
}

# Function to clean up topics
cleanup_topics() {
    print_status "Cleaning up Kafka topics..."
    
    # Check if cluster is running
    if ! docker exec $KAFKA_CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP_SERVERS --list >/dev/null 2>&1; then
        print_warning "⚠️  Kafka cluster is not accessible. Cannot clean topics."
        print_status "Start the cluster first with: docker-compose up -d"
        return 1
    fi
    
    local topics=$(docker exec $KAFKA_CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP_SERVERS --list 2>/dev/null | grep -v "^__")
    
    if [ -z "$topics" ]; then
        print_warning "⚠️  No user topics found to clean up"
        return 0
    fi
    
    print_warning "🗑️  Found topics:"
    echo "$topics" | while read topic; do
        echo "    - $topic"
    done
    echo
    
    if confirm "Delete all user topics? System topics will be preserved." "n"; then
        echo "$topics" | while read topic; do
            if docker exec $KAFKA_CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP_SERVERS --delete --topic "$topic" >/dev/null 2>&1; then
                print_success "✅ Deleted topic: $topic"
            else
                print_warning "⚠️  Failed to delete topic: $topic"
            fi
        done
        print_success "🎉 Topic cleanup completed!"
    else
        print_status "👍 Topics preserved."
    fi
}

# Function to cleanup consumer groups
cleanup_consumer_groups() {
    print_status "Cleaning up consumer groups..."
    
    # Check if cluster is running
    if ! docker exec $KAFKA_CONTAINER kafka-consumer-groups --bootstrap-server $BOOTSTRAP_SERVERS --list >/dev/null 2>&1; then
        print_warning "⚠️  Kafka cluster is not accessible. Cannot clean consumer groups."
        return 1
    fi
    
    local groups=$(docker exec $KAFKA_CONTAINER kafka-consumer-groups --bootstrap-server $BOOTSTRAP_SERVERS --list 2>/dev/null)
    
    if [ -z "$groups" ]; then
        print_warning "⚠️  No consumer groups found"
        return 0
    fi
    
    print_warning "🗑️  Found consumer groups:"
    echo "$groups" | while read group; do
        echo "    - $group"
    done
    echo
    
    if confirm "Delete all consumer groups?" "n"; then
        echo "$groups" | while read group; do
            if docker exec $KAFKA_CONTAINER kafka-consumer-groups --bootstrap-server $BOOTSTRAP_SERVERS --delete --group "$group" >/dev/null 2>&1; then
                print_success "✅ Deleted consumer group: $group"
            else
                print_warning "⚠️  Failed to delete consumer group (might be active): $group"
            fi
        done
        print_success "🎉 Consumer groups cleanup completed!"
    else
        print_status "👍 Consumer groups preserved."
    fi
}

# Function to clean up logs
cleanup_logs() {
    print_status "Cleaning up Docker logs..."
    
    local containers=$(docker ps -a --format "{{.Names}}" | grep -E "(kafka|zookeeper)")
    
    if [ -z "$containers" ]; then
        print_warning "⚠️  No Kafka/ZooKeeper containers found"
        return 0
    fi
    
    if confirm "Clear all container logs?" "y"; then
        echo "$containers" | while read container; do
            if docker logs "$container" >/dev/null 2>&1; then
                # Truncate logs by restarting container (Docker doesn't have direct log cleanup)
                print_status "📝 Container $container has logs (restart container to clear)"
            fi
        done
        
        # Clear Docker system logs
        docker system prune -f >/dev/null 2>&1 || true
        print_success "🎉 System cleanup completed!"
    else
        print_status "👍 Logs preserved."
    fi
}

# Function to show cluster status
show_status() {
    echo
    print_status "========================================="
    print_status "Kafka Cluster Status"
    print_status "========================================="
    
    # Check docker-compose status
    if check_compose_status; then
        print_success "✅ Docker Compose is active"
        echo
        print_status "Container Status:"
        docker-compose ps
    else
        print_warning "⚠️  Docker Compose is not running"
    fi
    
    echo
    print_status "Docker Resources:"
    
    # Show containers
    local containers=$(docker ps -a --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" | grep -E "(kafka|zookeeper)" || echo "No Kafka/ZooKeeper containers")
    echo "📦 Containers:"
    echo "$containers"
    
    echo
    # Show volumes
    local volumes=$(docker volume ls --format "table {{.Name}}\t{{.Driver}}" | grep -E "(kafka|zookeeper)" || echo "No Kafka/ZooKeeper volumes")
    echo "💾 Volumes:"
    echo "$volumes"
    
    echo
    # Show images
    local images=$(docker images --format "table {{.Repository}}:{{.Tag}}\t{{.Size}}" | grep -E "(kafka|zookeeper)" || echo "No Kafka/ZooKeeper images")
    echo "🖼️  Images:"
    echo "$images"
}

# Function to perform full cleanup
full_cleanup() {
    print_warning "🚨 FULL CLEANUP MODE"
    print_warning "This will remove EVERYTHING related to the Kafka cluster!"
    print_warning "- All containers"
    print_warning "- All data volumes (ALL DATA WILL BE LOST!)"
    print_warning "- All Docker images"
    print_warning "- All topics and consumer groups"
    echo
    
    if ! confirm "Are you ABSOLUTELY SURE you want to perform a full cleanup?" "n"; then
        print_status "👍 Full cleanup cancelled."
        return 0
    fi
    
    echo
    print_warning "⚠️  Last chance! This action cannot be undone!"
    if ! confirm "Proceed with full cleanup?" "n"; then
        print_status "👍 Full cleanup cancelled."
        return 0
    fi
    
    echo
    print_status "🧹 Starting full cleanup..."
    
    # Stop cluster first
    stop_cluster
    
    # Remove everything
    remove_containers
    remove_volumes
    remove_images
    
    # Clean up any remaining Docker resources
    docker system prune -f >/dev/null 2>&1 || true
    
    print_success "🎉 Full cleanup completed!"
    print_status "Your system is now clean of all Kafka cluster resources."
}

# Function to show help
show_help() {
    echo
    echo "🧹 Kafka Cluster Cleanup Script"
    echo "================================"
    echo
    echo "Usage: $0 [COMMAND]"
    echo
    echo "Commands:"
    echo "  stop              Stop the Kafka cluster (docker-compose down)"
    echo "  topics            Clean up all user topics"
    echo "  groups            Clean up all consumer groups"
    echo "  containers        Remove all Kafka/ZooKeeper containers"
    echo "  volumes           Remove all data volumes (⚠️  DESTROYS DATA!)"
    echo "  images            Remove all Kafka/ZooKeeper Docker images"
    echo "  logs              Clean up container logs and system cache"
    echo "  status            Show current cluster status"
    echo "  full              Full cleanup (⚠️  DESTROYS EVERYTHING!)"
    echo "  help              Show this help message"
    echo
    echo "Interactive Mode (no command):"
    echo "  $0                Run in interactive mode with menu"
    echo
    echo "Examples:"
    echo "  $0 stop           # Stop cluster gracefully"
    echo "  $0 topics         # Remove all topics"
    echo "  $0 status         # Check cluster status"
    echo "  $0 full           # Complete cleanup (⚠️  dangerous!)"
    echo
    echo "⚠️  WARNING: Some operations will permanently delete data!"
    echo "    Always backup important data before cleanup operations."
    echo
}

# Interactive menu
show_menu() {
    echo
    echo "🧹 Kafka Cluster Cleanup Menu"
    echo "=============================="
    echo
    echo "1️⃣   Stop cluster (graceful shutdown)"
    echo "2️⃣   Clean up topics"
    echo "3️⃣   Clean up consumer groups"
    echo "4️⃣   Remove containers"
    echo "5️⃣   Remove volumes (⚠️  DESTROYS DATA!)"
    echo "6️⃣   Remove images"
    echo "7️⃣   Clean up logs"
    echo "8️⃣   Show cluster status"
    echo "9️⃣   Full cleanup (⚠️  DESTROYS EVERYTHING!)"
    echo "0️⃣   Exit"
    echo
    print_question "Choose an option (0-9): "
    read -n 1 -r choice
    echo
    
    case $choice in
        1) stop_cluster ;;
        2) cleanup_topics ;;
        3) cleanup_consumer_groups ;;
        4) remove_containers ;;
        5) remove_volumes ;;
        6) remove_images ;;
        7) cleanup_logs ;;
        8) show_status ;;
        9) full_cleanup ;;
        0) print_status "👋 Goodbye!"; exit 0 ;;
        *) print_error "❌ Invalid option. Please choose 0-9."; show_menu ;;
    esac
}

# Main script execution
main() {
    echo
    echo "🚀 Kafka Cluster Cleanup Tool"
    echo "=============================="
    echo
    
    # If no arguments provided, show interactive menu
    if [ $# -eq 0 ]; then
        while true; do
            show_menu
            echo
            if confirm "Do you want to perform another cleanup operation?" "n"; then
                continue
            else
                break
            fi
        done
        print_status "👋 Cleanup session ended."
        return 0
    fi
    
    # Process command line arguments
    case $1 in
        stop)
            stop_cluster
            ;;
        topics)
            cleanup_topics
            ;;
        groups)
            cleanup_consumer_groups
            ;;
        containers)
            remove_containers
            ;;
        volumes)
            remove_volumes
            ;;
        images)
            remove_images
            ;;
        logs)
            cleanup_logs
            ;;
        status)
            show_status
            ;;
        full)
            full_cleanup
            ;;
        help)
            show_help
            ;;
        *)
            print_error "Unknown command: $1"
            show_help
            exit 1
            ;;
    esac
}

# Execute main function with all arguments
main "$@"