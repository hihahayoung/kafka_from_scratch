"""Unit tests for storage components."""

import pytest
import os
from src.core.message import Message
from src.storage.log_segment import LogSegment
from src.storage.partition import Partition
from src.utils.exceptions import NotLeaderException, OffsetOutOfRangeException

class TestLogSegment:
    """Test LogSegment functionality."""

    def test_append_message(self, log_segment, sample_message):
        """Test appending a message to log segment."""
        offset = log_segment.append(sample_message)
        assert offset == 0
        assert log_segment.current_offset == 1

    def test_append_multiple_messages(self, log_segment):
        """Test appending multiple messages."""
        messages = []
        for i in range(5):
            msg = Message(key=f"key-{i}", value=f"value-{i}")
            offset = log_segment.append(msg)
            assert offset == i
            messages.append(msg)

        assert log_segment.current_offset == 5

    def test_read_messages(self, log_segment):
        """Test reading messages from log segment."""
        # Append some messages
        for i in range(5):
            msg = Message(key=f"key-{i}", value=f"value-{i}")
            log_segment.append(msg)

        # Read messages
        messages = log_segment.read(start_offset=0, max_messages=3)
        assert len(messages) == 3
        assert messages[0].offset == 0
        assert messages[0].value == "value-0"
        assert messages[2].offset == 2

    def test_read_with_offset(self, log_segment):
        """Test reading messages with specific offset."""
        # Append messages
        for i in range(5):
            msg = Message(value=f"value-{i}")
            log_segment.append(msg)

        # Read from offset 2
        messages = log_segment.read(start_offset=2, max_messages=2)
        assert len(messages) == 2
        assert messages[0].offset == 2
        assert messages[0].value == "value-2"

    def test_read_last(self, log_segment):
        """Test reading last N messages."""
        # Append messages
        for i in range(5):
            msg = Message(value=f"value-{i}")
            log_segment.append(msg)

        # Read last 2
        messages = log_segment.read_last(count=2)
        assert len(messages) == 2
        assert messages[0].value == "value-3"
        assert messages[1].value == "value-4"

    def test_get_last_offset(self, log_segment):
        """Test getting last offset."""
        assert log_segment.get_last_offset() is None

        # Append a message
        log_segment.append(Message(value="test"))
        assert log_segment.get_last_offset() == 0

        # Append another
        log_segment.append(Message(value="test2"))
        assert log_segment.get_last_offset() == 1

class TestPartition:
    """Test Partition functionality."""

    def test_create_partition(self, partition):
        """Test partition creation."""
        assert partition.topic == "test-topic"
        assert partition.partition_id == 0
        assert partition.is_leader is True
        assert partition.leader_broker == 0
        assert partition.replicas == [0, 1, 2]

    def test_append_as_leader(self, partition, sample_message):
        """Test appending message as leader."""
        offset = partition.append(sample_message)
        assert offset == 0
        assert partition.leo == 1
        assert partition.high_watermark == 1

    def test_append_as_follower_fails(self, temp_data_dir):
        """Test that followers cannot append."""
        partition = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=temp_data_dir,
            is_leader=False,
            leader_broker=1,
            replicas=[0, 1, 2]
        )

        with pytest.raises(NotLeaderException):
            partition.append(Message(value="test"))

    def test_read_messages(self, partition):
        """Test reading messages from partition."""
        # Append messages
        for i in range(5):
            partition.append(Message(value=f"value-{i}"))

        # Simulate followers reporting replication progress
        # This advances the high watermark so consumers can read
        for broker_id in partition.replicas:
            if broker_id != partition.leader_broker:
                partition.update_isr(broker_id, 4)  # Followers replicated up to offset 4

        # Read messages (now HW should be advanced)
        messages = partition.read(start_offset=0, max_messages=3)
        assert len(messages) == 3
        assert messages[0].value == "value-0"

    def test_read_respects_high_watermark(self, partition):
        """Test that consumer reads respect high watermark."""
        # Append messages
        for i in range(5):
            partition.append(Message(value=f"value-{i}"))

        # Manually lower high watermark
        partition.high_watermark = 3

        # Consumer read should only return up to HW
        messages = partition.read(start_offset=0, max_messages=10)
        assert len(messages) == 3

    def test_read_uncommitted(self, partition):
        """Test reading uncommitted messages."""
        # Append messages
        for i in range(5):
            partition.append(Message(value=f"value-{i}"))

        # Lower high watermark
        partition.high_watermark = 3

        # Read uncommitted should return all
        messages = partition.read(
            start_offset=0,
            max_messages=10,
            consumer_can_read_uncommitted=True
        )
        assert len(messages) == 5

    def test_update_isr(self, partition):
        """Test updating ISR."""
        # Initially all replicas are in ISR (0, 1, 2 from fixture)
        assert partition.isr == [0, 1, 2]

        # Simulate a new follower (broker 3) catching up
        partition.replicas.append(3)
        partition.update_isr(broker_id=3, replicated_offset=0)
        assert 3 in partition.isr

        # Simulate follower falling behind (lag > 5)
        partition.leo = 10
        partition.update_isr(broker_id=3, replicated_offset=2)
        assert 3 not in partition.isr

    def test_isr_removal_on_high_lag(self, partition):
        """Test that followers are removed from ISR when lagging."""
        # All replicas in ISR initially
        assert 1 in partition.isr
        assert 2 in partition.isr

        # Simulate messages being written, increasing LEO
        partition.leo = 20

        # Broker 1 reports replicated offset with high lag (> 5)
        partition.update_isr(broker_id=1, replicated_offset=10)
        assert 1 not in partition.isr

        # Broker 2 reports replicated offset within acceptable lag (<= 5)
        partition.update_isr(broker_id=2, replicated_offset=18)
        assert 2 in partition.isr

    def test_get_replication_data(self, partition):
        """Test getting replication data."""
        # Append messages
        for i in range(3):
            partition.append(Message(value=f"value-{i}"))

        # Get replication data
        data = partition.get_replication_data(from_offset=1)
        assert len(data) == 2
        assert data[0]['value'] == "value-1"
        assert data[1]['value'] == "value-2"

    def test_offset_out_of_range(self, partition):
        """Test offset out of range error."""
        with pytest.raises(OffsetOutOfRangeException):
            partition.read(start_offset=-1)