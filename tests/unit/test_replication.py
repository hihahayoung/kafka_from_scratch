"""Unit tests for replication functionality."""

import pytest
import tempfile
import os
from src.storage.partition import Partition
from src.core.message import Message

class TestReplication:
    """Test replication between leader and followers."""

    def test_follower_maintains_log_file(self, temp_data_dir):
        """Test that followers maintain their own log files."""
        # Create leader partition
        leader_dir = os.path.join(temp_data_dir, "leader")
        leader = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=leader_dir,
            is_leader=True,
            leader_broker=0,
            replicas=[0, 1, 2]
        )

        # Create follower partition
        follower_dir = os.path.join(temp_data_dir, "follower")
        follower = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=follower_dir,
            is_leader=False,
            leader_broker=0,
            replicas=[0, 1, 2]
        )

        # Both should have log segments initialized
        assert leader.log_segment is not None
        assert follower.log_segment is not None

        # Both should have log files created
        leader_log_path = os.path.join(leader_dir, "topics/test-topic/partition_0/00000000000000000000.log")
        follower_log_path = os.path.join(follower_dir, "topics/test-topic/partition_0/00000000000000000000.log")

        assert os.path.exists(leader_log_path)
        assert os.path.exists(follower_log_path)

    def test_follower_replicates_messages(self, temp_data_dir):
        """Test that followers replicate messages from leader."""
        # Create leader partition
        leader_dir = os.path.join(temp_data_dir, "leader")
        leader = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=leader_dir,
            is_leader=True,
            leader_broker=0,
            replicas=[0, 1]
        )

        # Create follower partition
        follower_dir = os.path.join(temp_data_dir, "follower")
        follower = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=follower_dir,
            is_leader=False,
            leader_broker=0,
            replicas=[0, 1]
        )

        # Leader appends messages
        messages_to_replicate = []
        for i in range(5):
            msg = Message(value=f"Message {i}", key=f"key-{i}")
            offset = leader.append(msg)
            msg.offset = offset
            messages_to_replicate.append(msg.model_dump())

        # Follower replicates the messages
        last_offset = follower.apply_replicated_data(messages_to_replicate)

        # Verify follower has replicated all messages
        assert last_offset == 4  # Last offset should be 4 (0-indexed)
        assert follower.leo == 5  # LEO should be 5

        # Verify follower can read its own replicated messages
        follower_messages = follower.read(0, 10, consumer_can_read_uncommitted=True)
        assert len(follower_messages) == 5

        # Verify message content matches
        for i, msg in enumerate(follower_messages):
            assert msg.value == f"Message {i}"
            assert msg.key == f"key-{i}"
            assert msg.offset == i

    def test_follower_avoids_duplicate_replication(self, temp_data_dir):
        """Test that followers don't duplicate messages when replicating."""
        # Create follower partition
        follower = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=temp_data_dir,
            is_leader=False,
            leader_broker=0,
            replicas=[0, 1]
        )

        # First batch of messages
        first_batch = [
            {"offset": 0, "value": "Message 0", "key": "key-0", "timestamp": 1000},
            {"offset": 1, "value": "Message 1", "key": "key-1", "timestamp": 1001},
        ]

        # Apply first batch
        follower.apply_replicated_data(first_batch)
        assert follower.leo == 2

        # Apply overlapping batch (includes message 1 again and new message 2)
        second_batch = [
            {"offset": 1, "value": "Message 1", "key": "key-1", "timestamp": 1001},
            {"offset": 2, "value": "Message 2", "key": "key-2", "timestamp": 1002},
        ]

        # Apply second batch
        follower.apply_replicated_data(second_batch)
        assert follower.leo == 3  # Should be 3, not 4

        # Verify no duplicates
        messages = follower.read(0, 10, consumer_can_read_uncommitted=True)
        assert len(messages) == 3
        assert messages[0].value == "Message 0"
        assert messages[1].value == "Message 1"
        assert messages[2].value == "Message 2"

    def test_follower_updates_metadata(self, temp_data_dir):
        """Test that followers properly update metadata after replication."""
        follower = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=temp_data_dir,
            is_leader=False,
            leader_broker=0,
            replicas=[0, 1, 2]
        )

        # Apply replicated messages
        messages = [
            {"offset": 0, "value": "Msg 0", "timestamp": 1000},
            {"offset": 1, "value": "Msg 1", "timestamp": 1001},
            {"offset": 2, "value": "Msg 2", "timestamp": 1002},
        ]

        last_offset = follower.apply_replicated_data(messages)

        # Check metadata
        metadata = follower.get_metadata()
        assert metadata['leo'] == 3
        assert metadata['is_leader'] is False
        assert metadata['leader'] == 0

        # Verify metadata file exists and contains correct data
        metadata_path = os.path.join(
            temp_data_dir,
            "topics/test-topic/partition_0/metadata.json"
        )
        assert os.path.exists(metadata_path)

    def test_leader_cannot_apply_replicated_data(self, temp_data_dir):
        """Test that leader cannot apply replicated data."""
        leader = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=temp_data_dir,
            is_leader=True,
            leader_broker=0,
            replicas=[0, 1]
        )

        messages = [{"offset": 0, "value": "Test", "timestamp": 1000}]

        with pytest.raises(Exception) as exc:
            leader.apply_replicated_data(messages)

        assert "Leader cannot apply replicated data" in str(exc.value)

    def test_follower_log_persistence(self, temp_data_dir):
        """Test that follower logs persist across restarts."""
        # Create follower and replicate some data
        follower = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=temp_data_dir,
            is_leader=False,
            leader_broker=0,
            replicas=[0, 1]
        )

        messages = [
            {"offset": 0, "value": "Persistent 0", "timestamp": 1000},
            {"offset": 1, "value": "Persistent 1", "timestamp": 1001},
        ]

        follower.apply_replicated_data(messages)
        follower.close()

        # Create new follower instance with same directory
        new_follower = Partition(
            topic="test-topic",
            partition_id=0,
            data_dir=temp_data_dir,
            is_leader=False,
            leader_broker=0,
            replicas=[0, 1]
        )

        # Should be able to read persisted messages
        persisted_messages = new_follower.read(0, 10, consumer_can_read_uncommitted=True)
        assert len(persisted_messages) == 2
        assert persisted_messages[0].value == "Persistent 0"
        assert persisted_messages[1].value == "Persistent 1"