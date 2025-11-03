# Kafka-like Message Broker

A simplified implementation of Apache Kafka's core concepts including topics, partitions, producers, consumers, and replication.

## Features

- **Multiple Brokers**: 3-broker cluster running on ports 5001, 5002, 5003
- **Topics & Partitions**: Configurable topics with multiple partitions
- **Replication**: Leader-follower replication with configurable replication factor
- **Producer/Consumer APIs**: RESTful APIs for producing and consuming messages
- **ISR Tracking**: In-Sync Replica tracking for data consistency
- **High Watermark**: Ensures consumers only see committed data
- **Offset Management**: Sequential offset tracking for message ordering
- **Swagger Documentation**: Interactive API documentation at `/swagger`
- **Append-only Log Storage**: Persistent message storage with log segments

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Broker 0   │     │  Broker 1   │     │  Broker 2   │
│  Port 5001  │     │  Port 5002  │     │  Port 5003  │
└─────────────┘     └─────────────┘     └─────────────┘
       │                   │                   │
       └───────────────────┴───────────────────┘
                           │
                    ┌──────────────┐
                    │   Topics     │
                    ├──────────────┤
                    │  Partitions  │
                    ├──────────────┤
                    │ Replication  │
                    └──────────────┘
```

## Setup

### 1. Create Virtual Environment

```bash
# Create virtual environment
python3 -m venv venv

# Activate virtual environment
# On macOS/Linux:
source venv/bin/activate
# On Windows:
venv\Scripts\activate
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

## Running the Cluster

### Start All Brokers

```bash
python run_cluster.py
```

This will:
- Start 3 broker instances on ports 5001, 5002, 5003
- Display cluster information and example commands
- Show URLs for Swagger documentation

### Individual Broker (for testing)

```bash
# Run a single broker (broker_id: 0, 1, or 2)
python src/broker/app.py 0
```

## API Usage

### Swagger Documentation

Once the cluster is running, access Swagger UI at:
- Broker 0: http://localhost:5001/swagger
- Broker 1: http://localhost:5002/swagger
- Broker 2: http://localhost:5003/swagger

### Create a Topic

```bash
curl -X POST http://localhost:5001/api/v1/topics \
  -H "Content-Type: application/json" \
  -d '{
    "name": "test-topic",
    "num_partitions": 3,
    "replication_factor": 3
  }'
```

### Produce Messages

```bash
# Simple message
curl -X POST http://localhost:5001/api/v1/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -d '{
    "value": "Hello Kafka!",
    "key": "message-1"
  }'

# Message with specific partition
curl -X POST http://localhost:5001/api/v1/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -d '{
    "value": "Partition 0 message",
    "key": "key-1",
    "partition": 0
  }'

# Message with headers
curl -X POST http://localhost:5001/api/v1/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -d '{
    "value": "Message with headers",
    "headers": {"source": "api", "version": "1.0"}
  }'
```

### Consume Messages

```bash
# Consume from beginning
curl "http://localhost:5001/api/v1/topics/test-topic/messages?offset=0&limit=10"

# Consume from specific partition
curl "http://localhost:5001/api/v1/topics/test-topic/partitions/0/messages?offset=0&limit=5"

# Consume with specific offset
curl "http://localhost:5001/api/v1/topics/test-topic/messages?offset=5&limit=10"
```

### Topic Management

```bash
# List all topics
curl http://localhost:5001/api/v1/topics

# Get topic metadata
curl http://localhost:5001/api/v1/topics/test-topic

# Delete topic
curl -X DELETE http://localhost:5001/api/v1/topics/test-topic
```

### Broker Health

```bash
# Check broker health
curl http://localhost:5001/api/v1/brokers/0/health

# List brokers
curl http://localhost:5001/api/v1/brokers
```

## Testing Scenarios

### 1. Basic Producer-Consumer Flow

```bash
# Terminal 1: Start the cluster
python run_cluster.py

# Terminal 2: Create topic
curl -X POST http://localhost:5001/api/v1/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "demo-topic", "num_partitions": 3, "replication_factor": 3}'

# Produce 10 messages
for i in {1..10}; do
  curl -X POST http://localhost:5001/api/v1/topics/demo-topic/messages \
    -H "Content-Type: application/json" \
    -d "{\"value\": \"Message $i\", \"key\": \"key-$i\"}"
done

# Consume messages
curl "http://localhost:5001/api/v1/topics/demo-topic/messages?offset=0&limit=20"
```

### 2. Testing Partition Distribution

```bash
# Create a topic with 3 partitions
curl -X POST http://localhost:5001/api/v1/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "partitioned-topic", "num_partitions": 3}'

# Send messages to different partitions
curl -X POST http://localhost:5001/api/v1/topics/partitioned-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "Partition 0", "partition": 0}'

curl -X POST http://localhost:5002/api/v1/topics/partitioned-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "Partition 1", "partition": 1}'

curl -X POST http://localhost:5003/api/v1/topics/partitioned-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "Partition 2", "partition": 2}'

# Read from each partition
curl "http://localhost:5001/api/v1/topics/partitioned-topic/partitions/0/messages?offset=0"
curl "http://localhost:5002/api/v1/topics/partitioned-topic/partitions/1/messages?offset=0"
curl "http://localhost:5003/api/v1/topics/partitioned-topic/partitions/2/messages?offset=0"
```

### 3. Testing Replication

The replication happens automatically between leader and followers. To observe:

1. Create a topic and produce messages
2. Check the data directories to see replication:

```bash
# Check leader partition (writes new messages)
ls -la data/broker_0/topics/test-topic/partition_0/

# Check follower partitions (replicated log files)
ls -la data/broker_1/topics/test-topic/partition_0/
ls -la data/broker_2/topics/test-topic/partition_0/

# All brokers should have the same log files with replicated data
# Leader writes new messages, followers fetch and append them
```

### 4. Testing High Watermark

The high watermark ensures consumers only see committed (replicated) data:

```bash
# Produce messages
curl -X POST http://localhost:5001/api/v1/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "Test message"}'

# Consume - will only see messages up to high watermark
curl "http://localhost:5001/api/v1/topics/test-topic/messages?offset=0"
```

### 5. Testing Offset Management

```bash
# Produce messages with keys for ordering
for i in {1..5}; do
  curl -X POST http://localhost:5001/api/v1/topics/test-topic/messages \
    -H "Content-Type: application/json" \
    -d "{\"value\": \"Ordered message $i\", \"key\": \"order\"}"
  sleep 1
done

# Consume from different offsets
curl "http://localhost:5001/api/v1/topics/test-topic/messages?offset=0&limit=2"
curl "http://localhost:5001/api/v1/topics/test-topic/messages?offset=2&limit=2"
curl "http://localhost:5001/api/v1/topics/test-topic/messages?offset=4&limit=2"
```

## Manual Error Testing & Recovery

Here are simple manual tests to see how the system handles errors and recovers:

### Test 1: Leader Broker Failure and Automatic Failover
This test shows automatic leader election when the leader broker fails.

```bash
# Terminal 1: Start all brokers
python run_cluster.py

# Terminal 2: Create a topic
curl -X POST http://localhost:5001/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "test-topic", "num_partitions": 1, "replication_factor": 3}'

# Check which broker is the leader (look for "leader" field)
curl http://localhost:5001/topics/test-topic
# Example response: {"partitions": {"0": {"leader": 0, "replicas": [0, 1, 2], "isr": [0]}}}

# Produce messages to the LEADER broker (if leader is 0, use port 5001)
curl -X POST http://localhost:5001/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "message-1"}'

# Try producing to a non-leader broker (should fail)
curl -X POST http://localhost:5002/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "message-2"}'
# Should return error: "Broker 1 is not the leader..."

# Terminal 1: Kill the leader broker
# If leader is broker 0, kill the process running on port 5001
# Press Ctrl+C to stop all brokers, then restart only brokers 1 and 2:
python src/broker/app.py 1  # In terminal 3
python src/broker/app.py 2  # In terminal 4

# Wait 10-15 seconds for automatic leader election

# Terminal 2: Check new leader (one of the remaining brokers should be elected)
curl http://localhost:5002/topics/test-topic
# Should show new leader (1 or 2)

# Produce to the NEW leader broker
curl -X POST http://localhost:5002/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "after-failover"}'

# Consume messages - all data should be available
curl http://localhost:5002/topics/test-topic/messages?offset=0
```

### Test 2: Invalid Operations
Test error handling with invalid requests.

```bash
# Start all brokers
python run_cluster.py

# Try to produce to non-existent topic
curl -X POST http://localhost:5001/topics/nonexistent/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "test"}'
# Should return error: Topic not found

# Create topic with invalid replication factor (more than brokers)
curl -X POST http://localhost:5001/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "invalid-topic", "num_partitions": 1, "replication_factor": 5}'
# Should handle gracefully

# Produce without required 'value' field
curl -X POST http://localhost:5001/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -d '{}'
# Should return error about missing value
```

### Quick Test Commands

```bash
# Start cluster
python run_cluster.py

# Create topic
curl -X POST http://localhost:5001/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "my-topic", "num_partitions": 1, "replication_factor": 3}'

# Produce message
curl -X POST http://localhost:5001/topics/my-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"value": "hello kafka"}'

# Consume messages
curl http://localhost:5001/topics/my-topic/messages?offset=0

# Check topic metadata
curl http://localhost:5001/topics/my-topic

# Check broker health
curl http://localhost:5001/health

# List all topics
curl http://localhost:5001/topics
```

## Running Tests

### Run All Tests

```bash
pytest
```

### Run Specific Test Files

```bash
# Test storage components
pytest tests/unit/test_storage.py -v

# Test broker functionality
pytest tests/unit/test_broker.py -v

# Test message components
pytest tests/unit/test_message.py -v
```

### Run with Coverage

```bash
pytest --cov=src tests/
```

## Using Python Client

```python
from src.core.producer import Producer
from src.core.consumer import Consumer

# Initialize producer
producer = Producer(broker_urls=[
    "http://localhost:5001",
    "http://localhost:5002",
    "http://localhost:5003"
])

# Send message
result = producer.send(
    topic="test-topic",
    value="Hello from Python client!",
    key="python-key"
)
print(f"Sent message to offset {result['offset']}")

# Initialize consumer
consumer = Consumer(broker_urls=[
    "http://localhost:5001",
    "http://localhost:5002",
    "http://localhost:5003"
])

# Fetch messages
messages = consumer.fetch(
    topic="test-topic",
    offset=0,
    max_messages=10
)

for msg in messages:
    print(f"Offset {msg.offset}: {msg.value}")

# Close clients
producer.close()
consumer.close()
```

## Data Storage

The system stores data in the following structure:

```
data/
├── broker_0/
│   └── topics/
│       └── {topic_name}/
│           └── partition_{n}/
│               ├── 00000000000000000000.log    # Append-only log file
│               ├── 00000000000000000000.index  # Offset index
│               └── metadata.json               # Partition metadata
├── broker_1/
└── broker_2/
```

## Troubleshooting

### Port Already in Use

If you get "Address already in use" error:

```bash
# Find and kill processes using the ports
lsof -i :5001
lsof -i :5002
lsof -i :5003

# Kill the processes
kill -9 <PID>
```

### Clean Data Directory

To start fresh:

```bash
# Remove all data
rm -rf data/

# The directories will be recreated on startup
```

### Logs

Check the console output for detailed logs including:
- Broker initialization
- Topic creation
- Message production/consumption
- Replication activities
- ISR updates

## Architecture Details

### Leader-Follower Replication

- Each partition has one leader and multiple followers
- Only the leader handles writes (accepts new messages from producers)
- Followers fetch data from the leader and maintain their own copy of the log
- All replicas (leader and followers) store the complete log for durability
- Leader tracks which followers are in-sync (ISR)

### High Watermark

- Represents the offset up to which data has been replicated
- Consumers can only read up to the high watermark
- Ensures data consistency across replicas

### Partition Assignment

- Partitions are distributed across brokers using round-robin
- Each broker can be leader for some partitions and follower for others
- Replication factor determines how many copies of data exist

## Future Enhancements (Placeholders)

The codebase includes placeholders for future features:

- **Controller**: Central metadata management (currently disabled)
- **Consumer Groups**: Coordinate multiple consumers (placeholder exists)
- **Compression**: Message compression support
- **Security**: Authentication and authorization
