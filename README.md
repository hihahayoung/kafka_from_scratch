# Kafka-like Message Broker

A simplified implementation of Apache Kafka's core concepts including topics, partitions, producers, consumers, leader-follower replication, consumer groups, and a web frontend for monitoring and testing.

## Features

- **3-Broker Cluster**: Running on ports 5001, 5002, 5003 with automatic leader election
- **Topics & Partitions**: Configurable topics with multiple partitions
- **Leader-Follower Replication**: Configurable replication factor with ISR tracking and follower offset monitoring
- **High Watermark**: Calculated as minimum offset across all ISR members - consumers only see fully replicated data
- **Min ISR Enforcement**: Writes rejected when in-sync replicas fall below threshold (configurable `min.insync.replicas`)
- **Consumer Group Coordinator**: Independent service (port 6001) managing consumer groups with automatic partition assignment and rebalancing
- **Web Frontend**: Dashboard for monitoring and Playground for interactive testing (port 3000)
- **Producer/Consumer APIs**: RESTful APIs with Swagger documentation
- **Offset Management**: Sequential offset tracking and consumer group offset commits
- **Append-only Log Storage**: Persistent message storage with log segments and index files
- **Fault Tolerance**: Automatic leader election, broker recovery, and ISR-based consistency guarantees

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Web Frontend (3000)                         │
│                    Dashboard  |  Playground                         │
└─────────────────────────────────────────────────────────────────────┘
                                    │
        ┌───────────────────────────┴───────────────────────────┐
        │                                                       │
        ▼                                                       ▼
┌───────────────────────────────────────────┐     ┌─────────────────────────┐
│              Broker Cluster               │     │  Consumer Group         │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐    │     │  Coordinator (6001)     │
│  │Broker 0 │  │Broker 1 │  │Broker 2 │    │     │                         │
│  │  5001   │  │  5002   │  │  5003   │    │     │  - Group Management     │
│  └─────────┘  └─────────┘  └─────────┘    │     │  - Partition Assignment │
│       │           │           │           │     │  - Heartbeat Monitoring │
│       └───────────┴───────────┘           │     │  - Rebalancing          │
│              Replication                  │     └─────────────────────────┘
└───────────────────────────────────────────┘
```

## Quick Start

### Setup

```bash
# Create and activate virtual environment
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### Running All Services

Run each command in a separate terminal:

```bash
# Terminal 1: Start the 3-broker cluster
python run_cluster.py

# Terminal 2: Start the Consumer Group Coordinator
python run_consumer_group.py

# Terminal 3: Start the Web Frontend
python run_frontend.py
```

### Access Points

| Service | URL | Description |
|---------|-----|-------------|
| Dashboard | http://localhost:3000/dashboard | Cluster monitoring |
| Playground | http://localhost:3000/playground | Interactive testing |
| Broker 0 Swagger | http://localhost:5001/swagger | API documentation |
| Broker 1 Swagger | http://localhost:5002/swagger | API documentation |
| Broker 2 Swagger | http://localhost:5003/swagger | API documentation |
| Coordinator Swagger | http://localhost:6001/swagger | Consumer group API docs |

### Run Individual Broker (for testing)

```bash
python src/broker/app.py <broker_id>  # broker_id: 0, 1, or 2
```

## API Usage

### Topic Management

```bash
# Create a topic
curl -X POST http://localhost:5001/api/v1/topics \
  -H "Content-Type: application/json" \
  -d '{
    "name": "test-topic",
    "num_partitions": 3,
    "replication_factor": 3
  }'

# List all topics
curl http://localhost:5001/api/v1/topics

# Get topic metadata
curl http://localhost:5001/api/v1/topics/test-topic

# Delete topic
curl -X DELETE http://localhost:5001/api/v1/topics/test-topic
```

### Produce Messages

```bash
# Simple message (partition auto-assigned via key hash or round-robin)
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
# Consume from all partitions
curl "http://localhost:5001/api/v1/topics/test-topic/messages?offset=0&limit=10"

# Consume from specific partition
curl "http://localhost:5001/api/v1/topics/test-topic/partitions/0/messages?offset=0&limit=5"
```

### Broker Health

```bash
# Check broker health
curl http://localhost:5001/health

# List brokers
curl http://localhost:5001/api/v1/brokers
```

## Consumer Group Coordinator

The Consumer Group Coordinator (port 6001) manages consumer groups independently of the brokers, providing:

- **Group Membership**: Join/leave consumer groups
- **Partition Assignment**: Automatic partition assignment using range or round-robin strategy
- **Heartbeat Monitoring**: Detects dead consumers (60s session timeout, 3s heartbeat interval)
- **Rebalancing**: Triggered when consumers join/leave or heartbeat expires

### Consumer Group API

```bash
# Join a consumer group
curl -X POST http://localhost:6001/api/v1/groups/my-group/join \
  -H "Content-Type: application/json" \
  -d '{
    "consumer_id": "consumer-1",
    "topics": ["test-topic"]
  }'

# Sync to get partition assignment (after join)
curl -X POST http://localhost:6001/api/v1/groups/my-group/sync \
  -H "Content-Type: application/json" \
  -d '{
    "member_id": "consumer-1-abc12345",
    "generation_id": 1
  }'

# Send heartbeat
curl -X POST http://localhost:6001/api/v1/groups/my-group/heartbeat \
  -H "Content-Type: application/json" \
  -d '{
    "member_id": "consumer-1-abc12345",
    "generation_id": 1
  }'

# Leave a group
curl -X POST http://localhost:6001/api/v1/groups/my-group/leave \
  -H "Content-Type: application/json" \
  -d '{"member_id": "consumer-1-abc12345"}'

# List all consumer groups
curl http://localhost:6001/api/v1/groups

# Get group details
curl http://localhost:6001/api/v1/groups/my-group

# Delete a group (force removes all members)
curl -X DELETE http://localhost:6001/api/v1/groups/my-group
```

### Consumer Group Flow

1. **Join**: Consumer sends join request with consumer_id and topics → receives member_id, generation_id, leader_id
2. **Sync**: Consumer syncs to get partition assignment from coordinator
3. **Heartbeat**: Consumer sends heartbeats every 3 seconds (session timeout: 60 seconds)
4. **Rebalance**: When consumers join/leave, coordinator triggers rebalance and consumers must re-sync

### GroupConsumer Python Client

```python
from src.core.group_consumer import GroupConsumer

# Create consumer with group management
consumer = GroupConsumer(
    group_id='my-group',
    consumer_id='consumer-1',
    coordinator_url='http://localhost:6001',
    broker_urls=['http://localhost:5001', 'http://localhost:5002', 'http://localhost:5003'],
    auto_commit=True,
    auto_commit_interval_ms=5000
)

# Subscribe to topics (joins group and gets partition assignment)
consumer.subscribe(['test-topic'])

# Poll for messages
while True:
    records = consumer.poll(timeout_ms=1000, max_messages=100)
    for record in records:
        print(f"Offset {record.offset}: {record.value}")

    # Manual commit (if auto_commit=False)
    # consumer.commit()

# Clean up (leaves group, commits final offsets)
consumer.close()
```

### Partition Callbacks

```python
def on_assigned(assignment):
    print(f"Partitions assigned: {assignment}")

def on_revoked(assignment):
    print(f"Partitions revoked: {assignment}")

consumer.set_partition_callbacks(
    on_assigned=on_assigned,
    on_revoked=on_revoked
)
```

## Web Frontend

The frontend runs independently on port 3000, so it stays up even if brokers restart.

### Dashboard Features

- **Broker Health**: Real-time status of all 3 brokers
- **Topics Overview**: List of topics with partition count and replication factor
- **Partition Details**: Leader, replicas, ISR, high watermark, and LEO for each partition
- **Consumer Groups**: List of groups with state, member count, and generation
- **Group Details**: Member list, partition assignments, and consumed messages

### Playground Features

- **Topic Management**: Create/delete topics with configurable partitions
- **Producer Control**: Add/remove color-coded producers, send messages with key/partition routing
- **Consumer Groups**: Create groups, add/remove consumers, watch partition rebalancing in real-time
- **Message Flow**: Visual animation of message routing to partitions
- **Message Viewer**: Fetch and display messages from any topic/partition with offset control

## Using Python Client (Without Consumer Groups)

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
print(f"Sent message to partition {result['partition']} at offset {result['offset']}")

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

## Testing

```bash
# Run all tests
pytest

# Run specific test file
pytest tests/unit/test_message.py -v
pytest tests/unit/test_storage.py -v
pytest tests/unit/test_broker.py -v
pytest tests/unit/test_replication.py -v
pytest tests/test_error_recovery.py -v

# Run tests with coverage
pytest --cov=src tests/
```

## Data Storage

```
data/
├── broker_0/
│   ├── topics/
│   │   └── {topic_name}/
│   │       └── partition_{n}/
│   │           ├── 00000000000000000000.log    # Append-only log file
│   │           ├── 00000000000000000000.index  # Offset index
│   │           └── metadata.json               # Partition metadata
│   └── consumer_offsets/
│       └── {group_id}.json                     # Committed offsets
├── broker_1/
└── broker_2/
```

## Configuration

- `config/broker_config.py`: Per-broker settings (ports, data dirs, replication intervals)
- `config/cluster_config.py`: Cluster-wide settings (default replication factor, min ISR)
- `config/consumer_group_config.py`: Coordinator settings (session timeout, heartbeat interval, assignment strategy)

## Testing Scenarios

### 1. Basic Producer-Consumer Flow

```bash
# Create topic and produce messages
curl -X POST http://localhost:5001/api/v1/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "demo-topic", "num_partitions": 3, "replication_factor": 3}'

for i in {1..10}; do
  curl -X POST http://localhost:5001/api/v1/topics/demo-topic/messages \
    -H "Content-Type: application/json" \
    -d "{\"value\": \"Message $i\", \"key\": \"key-$i\"}"
done

# Consume messages
curl "http://localhost:5001/api/v1/topics/demo-topic/messages?offset=0&limit=20"
```

### 2. Consumer Group Rebalancing

```bash
# Create a topic
curl -X POST http://localhost:5001/api/v1/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "group-topic", "num_partitions": 6, "replication_factor": 3}'

# Join 3 consumers to a group (each gets 2 partitions with range strategy)
for i in 1 2 3; do
  curl -X POST http://localhost:6001/api/v1/groups/test-group/join \
    -H "Content-Type: application/json" \
    -d "{\"consumer_id\": \"consumer-$i\", \"topics\": [\"group-topic\"]}"
done

# Check group details to see partition assignment
curl http://localhost:6001/api/v1/groups/test-group
```

### 3. Leader Failover

```bash
# Start cluster and create topic
python run_cluster.py

curl -X POST http://localhost:5001/api/v1/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "failover-topic", "num_partitions": 1, "replication_factor": 3}'

# Check leader
curl http://localhost:5001/api/v1/topics/failover-topic

# Kill leader broker (Ctrl+C on cluster, then restart only non-leader brokers)
# New leader will be elected automatically

# Verify new leader
curl http://localhost:5002/api/v1/topics/failover-topic
```

## Troubleshooting

### Port Already in Use

```bash
# Find and kill processes using the ports
lsof -i :5001 -i :5002 -i :5003 -i :6001 -i :3000
kill -9 <PID>
```

### Clean Start

```bash
# Remove all data directories
rm -rf data/
```

### Check Logs

All services output detailed logs including:
- Broker initialization and topic creation
- Message production/consumption
- Replication activities and ISR updates
- Consumer group joins, leaves, and rebalances
- Heartbeat status and session expirations

## Architecture Details

### Leader-Follower Replication

- Each partition has one leader and multiple followers
- Only the leader handles writes (accepts new messages from producers)
- Followers fetch data from the leader via `/internal/replicate/{topic}/{partition}`
- Leader tracks each follower's replicated offset in `follower_offsets` dictionary
- Leader tracks which followers are in-sync (ISR) - replicas within 5 messages of leader LEO
- Writes are rejected with `NotEnoughReplicasException` if ISR size < `min.insync.replicas`

### High Watermark (HW)

- Represents the **minimum** offset replicated across **all** ISR members
- Calculated as: `HW = min(leader_LEO, follower1_offset+1, follower2_offset+1, ...)`
- HW only advances when followers report their replication progress to the leader
- Consumers can only read up to the high watermark
- Ensures data consistency - any message a consumer reads will survive leader failures

### Log End Offset (LEO)

- The next offset to be written
- Leader's LEO advances immediately on write
- Follower's LEO advances on successful replication
- HW ≤ LEO always (HW catches up as followers replicate)

### Min In-Sync Replicas

- Configurable via `min_insync_replicas` in cluster config (default: 2)
- Writes are rejected if current ISR size is less than this threshold
- Provides durability guarantee - messages are replicated to at least N brokers before being acknowledged
- Trade-off: higher min ISR = more durable but less available during broker failures

### Consumer Group States

- **Empty**: No active members
- **PreparingRebalance**: Waiting for members to rejoin
- **CompletingRebalance**: Distributing partition assignments
- **Stable**: Normal operation, all members have assignments

### Partition Assignment Strategies

- **Range**: Assigns contiguous partitions to each consumer (default)
- **Round-Robin**: Distributes partitions evenly across consumers

### Producer Partition Selection

When producing messages, the partition is determined as follows:

1. **Explicit partition**: If `partition` is specified in the request, use that partition
2. **Key-based hashing**: If a `key` is provided, use `hash(key) % num_partitions` for consistent routing
3. **No key/partition**: Each broker only writes to partitions it leads

**Important**: Each broker is the leader for specific partitions only:
- Broker 0 (port 5001): Leader for partition 0
- Broker 1 (port 5002): Leader for partition 1
- Broker 2 (port 5003): Leader for partition 2

To distribute messages across all partitions, you should either:
- Provide different keys (messages with same key always go to same partition)
- Explicitly specify different partition IDs
- Send requests to different brokers (each broker writes to its leader partition)

This is a simplification compared to real Kafka, where the client handles partition selection and routing to the correct broker transparently.

### Replication Flow

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Replication Data Flow                         │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│   1. Producer ──► Leader Broker                                      │
│                       │                                              │
│                       ├── Check ISR size ≥ min.insync.replicas       │
│                       ├── append() ──► LEO advances                  │
│                       │                                              │
│   2. Followers periodically fetch from leader (every 1s)            │
│                       │                                              │
│       ┌───────────────┼───────────────┐                              │
│       ▼               ▼               ▼                              │
│   Follower 0      Follower 1      Follower N                        │
│       │               │               │                              │
│       └───────────────┴───────────────┘                              │
│                       │                                              │
│   3. Followers report replicated offset to leader                   │
│                       │                                              │
│                       ▼                                              │
│   4. Leader updates:                                                │
│      • follower_offsets[broker_id] = replicated_offset              │
│      • ISR membership (add if lag ≤ 5, remove if lag > 5)           │
│      • HW = min(all ISR offsets)                                    │
│                                                                      │
│   5. Consumers read up to HW (committed messages only)              │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### CAP Theorem Trade-offs

This implementation is a **CP system** (Consistency + Partition Tolerance):

- **Consistency**: Consumers only read messages up to the high watermark (minimum offset replicated to all ISR members). This guarantees that any message a consumer reads will survive leader failures.

- **Partition Tolerance**: The system handles network partitions gracefully. If a broker becomes unreachable, other brokers detect the failure and elect new partition leaders.

- **Availability Trade-off**:
  - During leader election, writes to that partition are temporarily unavailable
  - If ISR size falls below `min.insync.replicas`, writes are rejected entirely
  - We prioritize data durability over availability
