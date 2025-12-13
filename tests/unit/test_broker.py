"""Unit tests for broker functionality."""

import pytest
from src.broker.broker import Broker
from src.utils.exceptions import TopicNotFoundException, PartitionNotFoundException

class TestBroker:
    """Test Broker functionality."""

    def test_broker_initialization(self, broker):
        """Test broker initialization."""
        assert broker.broker_id == 0
        assert broker.topic_manager is not None
        assert broker.replication_manager is not None

    def test_create_topic(self, broker):
        """Test creating a topic."""
        metadata = broker.create_topic(
            name="test-topic",
            num_partitions=3,
            replication_factor=3
        )

        assert metadata['name'] == "test-topic"
        assert metadata['num_partitions'] == 3
        assert metadata['replication_factor'] == 3

    def test_create_duplicate_topic(self, broker):
        """Test creating duplicate topic returns existing."""
        metadata1 = broker.create_topic("test-topic")
        metadata2 = broker.create_topic("test-topic")
        assert metadata1['name'] == metadata2['name']

    def test_produce_message(self, broker):
        """Test producing a message."""
        # Create topic first
        broker.create_topic("test-topic")

        # Produce message
        result = broker.produce_message(
            topic_name="test-topic",
            value="Hello Kafka",
            key="key1"
        )

        assert result['topic'] == "test-topic"
        assert result['offset'] == 0
        assert 'partition' in result
        assert 'timestamp' in result

    def test_produce_to_nonexistent_topic(self, broker):
        """Test producing to non-existent topic."""
        with pytest.raises(TopicNotFoundException):
            broker.produce_message(
                topic_name="nonexistent",
                value="test"
            )

    def test_consume_messages(self, broker):
        """Test consuming messages."""
        # Create topic and produce messages
        broker.create_topic("test-topic")

        for i in range(5):
            broker.produce_message(
                topic_name="test-topic",
                value=f"Message {i}"
            )

        # Simulate follower replication progress (required for HW to advance)
        # In real Kafka, HW only advances when ISR members replicate the data
        topic = broker.topic_manager.get_topic("test-topic")
        partition = topic.get_partition(0)
        for replica_id in partition.replicas:
            if replica_id != partition.leader_broker:
                partition.update_isr(replica_id, 4)  # Offset 4 = last message

        # Consume messages
        result = broker.consume_messages(
            topic_name="test-topic",
            offset=0,
            max_messages=3
        )

        assert len(result['messages']) == 3
        assert result['messages'][0]['value'] == "Message 0"
        assert result['messages'][2]['value'] == "Message 2"

    def test_consume_from_nonexistent_topic(self, broker):
        """Test consuming from non-existent topic."""
        with pytest.raises(TopicNotFoundException):
            broker.consume_messages(topic_name="nonexistent")

    def test_get_broker_info(self, broker):
        """Test getting broker info."""
        info = broker.get_broker_info()

        assert info['broker_id'] == 0
        assert info['host'] == 'localhost'
        assert info['port'] == 5001
        assert info['status'] == 'running'
        assert isinstance(info['topics'], list)

    def test_get_topics(self, broker):
        """Test listing topics."""
        # Initially no topics
        topics = broker.get_topics()
        assert len(topics) == 0

        # Create topics
        broker.create_topic("topic1")
        broker.create_topic("topic2")

        # List topics
        topics = broker.get_topics()
        assert len(topics) == 2

    def test_get_topic_metadata(self, broker):
        """Test getting topic metadata."""
        broker.create_topic("test-topic", num_partitions=2)

        metadata = broker.get_topic_metadata("test-topic")
        assert metadata['name'] == "test-topic"
        assert metadata['num_partitions'] == 2

    def test_get_nonexistent_topic_metadata(self, broker):
        """Test getting metadata for non-existent topic."""
        with pytest.raises(TopicNotFoundException):
            broker.get_topic_metadata("nonexistent")

    def test_delete_topic(self, broker):
        """Test deleting a topic."""
        # Create topic
        broker.create_topic("test-topic")
        assert len(broker.get_topics()) == 1

        # Delete topic
        broker.delete_topic("test-topic")
        assert len(broker.get_topics()) == 0

    def test_produce_with_partition(self, broker):
        """Test producing to specific partition."""
        broker.create_topic("test-topic", num_partitions=3)

        # Produce to partition 0
        result = broker.produce_message(
            topic_name="test-topic",
            value="Partition test",
            partition_id=0
        )

        # Since we're broker 0 and partition 0 leader is broker 0 (round-robin)
        assert result['partition'] == 0