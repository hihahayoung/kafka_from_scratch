/**
 * API Client for Kafka Dashboard
 */

const BROKER_URLS = [
    'http://localhost:5001',
    'http://localhost:5002',
    'http://localhost:5003'
];

const COORDINATOR_URL = 'http://localhost:6001';

/**
 * Make a request to any available broker
 */
async function brokerRequest(path, options = {}) {
    let lastError = null;

    for (const brokerUrl of BROKER_URLS) {
        try {
            const response = await fetch(`${brokerUrl}${path}`, {
                ...options,
                headers: {
                    'Content-Type': 'application/json',
                    ...options.headers
                }
            });

            if (response.ok) {
                return await response.json();
            } else if (response.status === 503) {
                // Not leader, try next broker
                continue;
            } else {
                lastError = new Error(`HTTP ${response.status}: ${await response.text()}`);
            }
        } catch (error) {
            lastError = error;
            continue;
        }
    }

    throw lastError || new Error('All brokers unavailable');
}

/**
 * Make a request to the coordinator
 */
async function coordinatorRequest(path, options = {}) {
    const response = await fetch(`${COORDINATOR_URL}${path}`, {
        ...options,
        headers: {
            'Content-Type': 'application/json',
            ...options.headers
        }
    });

    if (!response.ok) {
        throw new Error(`HTTP ${response.status}: ${await response.text()}`);
    }

    return await response.json();
}

// Topic APIs
async function listTopics() {
    return brokerRequest('/api/v1/topics');
}

async function getTopic(topicName) {
    // Fetch from all brokers and merge partition data
    // Broker URLs correspond to broker IDs: 5001->0, 5002->1, 5003->2
    const brokerIdMap = {
        'http://localhost:5001': 0,
        'http://localhost:5002': 1,
        'http://localhost:5003': 2
    };

    const results = await Promise.allSettled(
        BROKER_URLS.map(async (brokerUrl) => {
            const response = await fetch(`${brokerUrl}/api/v1/topics/${topicName}`, {
                headers: { 'Content-Type': 'application/json' }
            });
            if (!response.ok) return null;
            const data = await response.json();
            data._brokerId = brokerIdMap[brokerUrl];
            return data;
        })
    );

    // Collect all successful results
    const successfulResults = results
        .filter(r => r.status === 'fulfilled' && r.value)
        .map(r => r.value);

    if (successfulResults.length === 0) {
        throw new Error('Could not fetch topic from any broker');
    }

    // Start with the first result as base
    const baseResult = { ...successfulResults[0] };
    baseResult.partitions = { ...baseResult.partitions };

    // Merge partition data from all brokers
    // - Use replicas from any broker that has them
    // - Use ISR and HW/LEO from the leader broker (authoritative source)
    for (const topic of successfulResults) {
        const brokerId = topic._brokerId;

        for (const [pid, partitionData] of Object.entries(topic.partitions || {})) {
            if (!baseResult.partitions[pid]) {
                baseResult.partitions[pid] = { ...partitionData };
            } else {
                // If this broker hosts the partition (has replicas data), use its replica list
                const hasReplicas = partitionData.replicas && partitionData.replicas.length > 0;
                const baseHasReplicas = baseResult.partitions[pid].replicas &&
                                        baseResult.partitions[pid].replicas.length > 0;

                if (hasReplicas && !baseHasReplicas) {
                    // This broker has replica info, base doesn't - use this one
                    baseResult.partitions[pid].replicas = partitionData.replicas;
                    baseResult.partitions[pid].leader = partitionData.leader;
                }

                // Always use ISR and HW/LEO from the leader broker (authoritative source)
                if (partitionData.leader === brokerId) {
                    baseResult.partitions[pid].isr = partitionData.isr || [];
                    baseResult.partitions[pid].high_watermark = partitionData.high_watermark || 0;
                    baseResult.partitions[pid].leo = partitionData.leo || 0;
                }
            }
        }
    }

    // Clean up internal field
    delete baseResult._brokerId;

    return baseResult;
}

async function createTopic(name, numPartitions = 1, replicationFactor = 3) {
    return brokerRequest('/api/v1/topics', {
        method: 'POST',
        body: JSON.stringify({
            name,
            num_partitions: numPartitions,
            replication_factor: replicationFactor
        })
    });
}

async function deleteTopic(topicName) {
    return brokerRequest(`/api/v1/topics/${topicName}`, {
        method: 'DELETE'
    });
}

// Message APIs
async function produceMessage(topic, value, key = null, partition = null) {
    const body = { value };
    if (key) body.key = key;
    if (partition !== null) body.partition = partition;

    return brokerRequest(`/api/v1/topics/${topic}/messages`, {
        method: 'POST',
        body: JSON.stringify(body)
    });
}

async function consumeMessages(topic, offset = 0, limit = 10, partition = null) {
    let path = `/api/v1/topics/${topic}`;
    if (partition !== null) {
        path += `/partitions/${partition}`;
    }
    path += `/messages?offset=${offset}&limit=${limit}`;

    return brokerRequest(path);
}

// Broker APIs
async function getBrokerHealth(brokerId) {
    const brokerUrl = BROKER_URLS[brokerId];
    try {
        const response = await fetch(`${brokerUrl}/health`);
        if (response.ok) {
            return { status: 'healthy', broker_id: brokerId };
        }
        return { status: 'unhealthy', broker_id: brokerId };
    } catch {
        return { status: 'unhealthy', broker_id: brokerId };
    }
}

async function getAllBrokerHealth() {
    const results = await Promise.all([
        getBrokerHealth(0),
        getBrokerHealth(1),
        getBrokerHealth(2)
    ]);
    return results;
}

// Consumer Group APIs
async function listConsumerGroups() {
    return coordinatorRequest('/api/v1/groups');
}

async function getConsumerGroup(groupId) {
    return coordinatorRequest(`/api/v1/groups/${groupId}`);
}

async function joinConsumerGroup(groupId, consumerId, topics) {
    return coordinatorRequest(`/api/v1/groups/${groupId}/join`, {
        method: 'POST',
        body: JSON.stringify({
            consumer_id: consumerId,
            topics: topics
        })
    });
}

async function syncConsumerGroup(groupId, memberId, generationId) {
    return coordinatorRequest(`/api/v1/groups/${groupId}/sync`, {
        method: 'POST',
        body: JSON.stringify({
            member_id: memberId,
            generation_id: generationId
        })
    });
}

async function leaveConsumerGroup(groupId, memberId) {
    return coordinatorRequest(`/api/v1/groups/${groupId}/leave`, {
        method: 'POST',
        body: JSON.stringify({
            member_id: memberId
        })
    });
}

async function deleteConsumerGroup(groupId) {
    return coordinatorRequest(`/api/v1/groups/${groupId}`, {
        method: 'DELETE'
    });
}

async function sendHeartbeat(groupId, memberId, generationId) {
    return coordinatorRequest(`/api/v1/groups/${groupId}/heartbeat`, {
        method: 'POST',
        body: JSON.stringify({
            member_id: memberId,
            generation_id: generationId
        })
    });
}

// Offset APIs
async function commitOffsets(groupId, offsets) {
    return brokerRequest(`/api/v1/consumer-groups/${groupId}/offsets`, {
        method: 'POST',
        body: JSON.stringify({ offsets })
    });
}

async function fetchOffsets(groupId, topics = null) {
    let path = `/api/v1/consumer-groups/${groupId}/offsets`;
    if (topics && topics.length > 0) {
        path += `?topics=${topics.join(',')}`;
    }
    return brokerRequest(path);
}

// Cluster Status API
async function getClusterStatus() {
    // Try each broker for the cluster status endpoint
    for (const brokerUrl of BROKER_URLS) {
        try {
            const response = await fetch(`${brokerUrl}/api/v1/cluster/status`);
            if (response.ok) {
                return await response.json();
            }
        } catch {
            continue;
        }
    }
    throw new Error('All brokers unavailable');
}

// SSE Connection for real-time updates
function connectToClusterStream(onMessage, onError) {
    const brokerUrl = BROKER_URLS[0]; // Connect to first broker
    const eventSource = new EventSource(`${brokerUrl}/api/v1/stream/cluster`);

    eventSource.onmessage = (event) => {
        try {
            const data = JSON.parse(event.data);
            onMessage(data);
        } catch (e) {
            console.error('Failed to parse SSE message:', e);
        }
    };

    eventSource.onerror = (error) => {
        if (onError) onError(error);
    };

    return eventSource;
}

// Global API object
window.KafkaAPI = {
    listTopics,
    getTopic,
    createTopic,
    deleteTopic,
    produceMessage,
    consumeMessages,
    getBrokerHealth,
    getAllBrokerHealth,
    getClusterStatus,
    connectToClusterStream,
    listConsumerGroups,
    getConsumerGroup,
    joinConsumerGroup,
    syncConsumerGroup,
    leaveConsumerGroup,
    deleteConsumerGroup,
    sendHeartbeat,
    commitOffsets,
    fetchOffsets,
    BROKER_URLS,
    COORDINATOR_URL
};
