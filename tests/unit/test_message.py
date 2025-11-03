"""Unit tests for message components."""

import pytest
import json
from src.core.message import Message, ProducerRecord, ConsumerRecord

class TestMessage:
    """Test Message class."""

    def test_message_creation(self):
        """Test creating a message."""
        msg = Message(
            key="test-key",
            value="test-value",
            headers={"h1": "v1"}
        )

        assert msg.key == "test-key"
        assert msg.value == "test-value"
        assert msg.headers == {"h1": "v1"}
        assert msg.timestamp > 0

    def test_message_defaults(self):
        """Test message with default values."""
        msg = Message(value="only-value")

        assert msg.value == "only-value"
        assert msg.key is None
        assert msg.offset is None
        assert msg.partition is None
        assert msg.headers == {}

    def test_calculate_checksum(self):
        """Test checksum calculation."""
        msg = Message(key="key", value="value")
        checksum1 = msg.calculate_checksum()

        # Same content should produce same checksum
        msg2 = Message(key="key", value="value", timestamp=msg.timestamp)
        checksum2 = msg2.calculate_checksum()

        assert checksum1 == checksum2

    def test_to_bytes_and_from_bytes(self):
        """Test serialization to/from bytes."""
        msg = Message(
            key="test-key",
            value="test-value",
            headers={"h1": "v1"},
            offset=10
        )

        # Serialize to bytes
        data = msg.to_bytes()
        assert isinstance(data, bytes)

        # Deserialize from bytes
        msg2 = Message.from_bytes(data)
        assert msg2.key == msg.key
        assert msg2.value == msg.value
        assert msg2.headers == msg.headers
        assert msg2.offset == msg.offset

    def test_to_log_format(self):
        """Test converting to log format."""
        msg = Message(key="key", value="value")
        log_line = msg.to_log_format()

        # Should be valid JSON
        data = json.loads(log_line)
        assert data['key'] == "key"
        assert data['value'] == "value"
        assert 'checksum' in data

    def test_from_log_format(self):
        """Test parsing from log format."""
        msg = Message(key="key", value="value", offset=5)
        log_line = msg.to_log_format()

        # Parse back
        msg2 = Message.from_log_format(log_line)
        assert msg2.key == msg.key
        assert msg2.value == msg.value
        assert msg2.offset == msg.offset

class TestProducerRecord:
    """Test ProducerRecord class."""

    def test_producer_record_creation(self):
        """Test creating a producer record."""
        record = ProducerRecord(
            topic="test-topic",
            value="test-value",
            key="test-key",
            partition=0,
            headers={"h1": "v1"}
        )

        assert record.topic == "test-topic"
        assert record.value == "test-value"
        assert record.key == "test-key"
        assert record.partition == 0
        assert record.headers == {"h1": "v1"}

    def test_producer_record_minimal(self):
        """Test producer record with minimal fields."""
        record = ProducerRecord(
            topic="test-topic",
            value="test-value"
        )

        assert record.topic == "test-topic"
        assert record.value == "test-value"
        assert record.key is None
        assert record.partition is None
        assert record.headers == {}

class TestConsumerRecord:
    """Test ConsumerRecord class."""

    def test_consumer_record_creation(self):
        """Test creating a consumer record."""
        record = ConsumerRecord(
            topic="test-topic",
            partition=0,
            offset=10,
            timestamp=123456789,
            key="test-key",
            value="test-value",
            headers={"h1": "v1"}
        )

        assert record.topic == "test-topic"
        assert record.partition == 0
        assert record.offset == 10
        assert record.timestamp == 123456789
        assert record.key == "test-key"
        assert record.value == "test-value"
        assert record.headers == {"h1": "v1"}

    def test_consumer_record_optional_fields(self):
        """Test consumer record with optional fields."""
        record = ConsumerRecord(
            topic="test-topic",
            partition=0,
            offset=0,
            timestamp=123456789,
            value="test-value"
        )

        assert record.key is None
        assert record.headers == {}