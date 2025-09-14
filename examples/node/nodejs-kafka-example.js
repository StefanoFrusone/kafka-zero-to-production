const { Kafka } = require('kafkajs');

/**
 * Kafka Node.js Example - Producer and Consumer
 * 
 * Installation: npm install kafkajs
 */

// Kafka configuration
const KAFKA_SERVERS = ['localhost:9092', 'localhost:9093', 'localhost:9094'];
const TOPIC_NAME = 'nodejs-demo-topic';
const CONSUMER_GROUP = 'nodejs-demo-group';

// Create Kafka instance
const kafka = Kafka({
    clientId: 'nodejs-kafka-demo',
    brokers: KAFKA_SERVERS,
    retry: {
        initialRetryTime: 100,
        retries: 8
    }
});

// Create producer and consumer
const producer = kafka.producer({
    maxInFlightRequests: 1,
    idempotent: true,
    transactionTimeout: 30000
});

const consumer = kafka.consumer({
    groupId: CONSUMER_GROUP,
    sessionTimeout: 30000,
    heartbeatInterval: 3000
});

async function runProducer() {
    try {
        console.log('Starting producer...\n');
        
        await producer.connect();
        console.log('Producer connected to Kafka');
        
        for (let i = 0; i < 10; i++) {
            const key = `key-${i}`;
            const message = {
                id: i,
                message: `Hello from Node.js producer! Message #${i}`,
                timestamp: new Date().toISOString(),
                source: 'nodejs-producer'
            };
            
            try {
                const result = await producer.send({
                    topic: TOPIC_NAME,
                    messages: [{
                        key: key,
                        value: JSON.stringify(message),
                        timestamp: Date.now()
                    }]
                });
                
                console.log(`Sent message ${i}:`);
                console.log(`  Key: ${key}`);
                console.log(`  Value: ${message.message}`);
                console.log(`  Topic: ${result[0].topicName}`);
                console.log(`  Partition: ${result[0].partition}`);
                console.log(`  Offset: ${result[0].baseOffset}`);
                console.log();
                
                await sleep(2000);
                
            } catch (error) {
                console.error(`Error sending message ${i}:`, error.message);
            }
        }
        
    } catch (error) {
        console.error('Producer error:', error.message);
    } finally {
        await producer.disconnect();
        console.log('Producer disconnected');
    }
}

async function runConsumer() {
    try {
        console.log('Starting consumer (waiting for messages)...');
        console.log('Press Ctrl+C to stop\n');
        
        await consumer.connect();
        console.log('Consumer connected to Kafka');
        
        await consumer.subscribe({ topic: TOPIC_NAME, fromBeginning: true });
        
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                try {
                    const key = message.key ? message.key.toString() : null;
                    const value = JSON.parse(message.value.toString());
                    const timestamp = new Date(parseInt(message.timestamp));
                    
                    console.log('Received message:');
                    console.log(`  Key: ${key}`);
                    console.log(`  Value: ${JSON.stringify(value, null, 2)}`);
                    console.log(`  Topic: ${topic}`);
                    console.log(`  Partition: ${partition}`);
                    console.log(`  Offset: ${message.offset}`);
                    console.log(`  Timestamp: ${timestamp.toISOString()}`);
                    console.log('-'.repeat(50));
                    
                } catch (error) {
                    console.error('Error processing message:', error.message);
                }
            }
        });
        
    } catch (error) {
        console.error('Consumer error:', error.message);
    }
}

async function runDemo() {
    console.log('Kafka Node.js Demo');
    console.log('==================');
    console.log(`Topic: ${TOPIC_NAME}`);
    console.log(`Servers: ${KAFKA_SERVERS.join(', ')}`);
    console.log('==================\n');
    
    // Handle graceful shutdown
    const gracefulShutdown = async () => {
        console.log('\nShutting down gracefully...');
        try {
            await consumer.disconnect();
            await producer.disconnect();
        } catch (error) {
            console.error('Error during shutdown:', error.message);
        }
        process.exit(0);
    };
    
    process.on('SIGINT', gracefulShutdown);
    process.on('SIGTERM', gracefulShutdown);
    
    // Start consumer in background
    runConsumer().catch(console.error);
    
    // Wait for consumer to initialize
    await sleep(3000);
    
    // Run producer
    await runProducer();
    
    // Keep process alive to see consumer output
    console.log('\nWaiting for consumer to process messages...');
    console.log('Press Ctrl+C to exit');
    
    // Keep alive for 30 seconds
    await sleep(30000);
    
    await gracefulShutdown();
}

// Utility function for sleep
function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

// Error handling for unhandled promise rejections
process.on('unhandledRejection', (reason, promise) => {
    console.error('Unhandled Rejection at:', promise, 'reason:', reason);
    process.exit(1);
});

// Run the demo
if (require.main === module) {
    runDemo().catch(error => {
        console.error('Demo failed:', error.message);
        process.exit(1);
    });
}

module.exports = {
    runProducer,
    runConsumer,
    runDemo
};
