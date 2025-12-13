"""Unit tests for consumer group components."""

import pytest
import time
import threading
from unittest.mock import Mock, patch, MagicMock

from src.consumer_group.models import (
    ConsumerMember,
    ConsumerGroup,
    GroupState,
    JoinGroupResponse,
    SyncGroupResponse,
    HeartbeatResponse
)
from src.consumer_group.partition_assignor import PartitionAssignor, get_assignor
from src.consumer_group.group_manager import GroupManager
from src.consumer_group.heartbeat_monitor import HeartbeatMonitor


class TestConsumerMember:
    """Test ConsumerMember model."""

    def test_member_creation(self):
        """Test creating a consumer member."""
        member = ConsumerMember.create(
            consumer_id="consumer-1",
            group_id="test-group",
            topics=["topic-a", "topic-b"]
        )

        assert member.consumer_id == "consumer-1"
        assert member.group_id == "test-group"
        assert member.subscribed_topics == ["topic-a", "topic-b"]
        assert member.member_id.startswith("consumer-1-")
        assert len(member.member_id) > len("consumer-1-")  # Has UUID suffix

    def test_member_heartbeat_update(self):
        """Test updating member heartbeat."""
        member = ConsumerMember.create("consumer-1", "group-1", ["topic-a"])
        old_heartbeat = member.last_heartbeat

        time.sleep(0.01)  # Small delay
        member.update_heartbeat()

        assert member.last_heartbeat > old_heartbeat

    def test_member_expiration(self):
        """Test member expiration check."""
        member = ConsumerMember.create("consumer-1", "group-1", ["topic-a"])

        # Not expired with large timeout
        assert not member.is_expired(session_timeout_ms=60000)

        # Simulate old heartbeat
        member.last_heartbeat = time.time() - 10  # 10 seconds ago

        # Should be expired with 5 second timeout
        assert member.is_expired(session_timeout_ms=5000)

        # Not expired with 15 second timeout
        assert not member.is_expired(session_timeout_ms=15000)


class TestConsumerGroup:
    """Test ConsumerGroup model."""

    def test_group_creation(self):
        """Test creating a consumer group."""
        group = ConsumerGroup(group_id="test-group")

        assert group.group_id == "test-group"
        assert group.state == GroupState.EMPTY
        assert group.generation_id == 0
        assert group.leader_id is None
        assert len(group.members) == 0

    def test_add_member(self):
        """Test adding members to a group."""
        group = ConsumerGroup(group_id="test-group")
        member1 = ConsumerMember.create("c1", "test-group", ["topic-a"])
        member2 = ConsumerMember.create("c2", "test-group", ["topic-a"])

        group.add_member(member1)
        assert len(group.members) == 1
        assert group.leader_id == member1.member_id  # First member becomes leader

        group.add_member(member2)
        assert len(group.members) == 2
        assert group.leader_id == member1.member_id  # Leader unchanged

    def test_remove_member(self):
        """Test removing members from a group."""
        group = ConsumerGroup(group_id="test-group")
        member1 = ConsumerMember.create("c1", "test-group", ["topic-a"])
        member2 = ConsumerMember.create("c2", "test-group", ["topic-a"])

        group.add_member(member1)
        group.add_member(member2)

        # Remove non-leader
        removed = group.remove_member(member2.member_id)
        assert removed.member_id == member2.member_id
        assert len(group.members) == 1
        assert group.leader_id == member1.member_id

        # Remove leader - new leader should be elected
        group.add_member(member2)
        removed = group.remove_member(member1.member_id)
        assert removed.member_id == member1.member_id
        assert group.leader_id == member2.member_id

    def test_remove_last_member(self):
        """Test removing the last member clears leader."""
        group = ConsumerGroup(group_id="test-group")
        member = ConsumerMember.create("c1", "test-group", ["topic-a"])

        group.add_member(member)
        assert group.leader_id == member.member_id

        group.remove_member(member.member_id)
        assert group.leader_id is None
        assert group.is_empty()

    def test_increment_generation(self):
        """Test generation ID increment."""
        group = ConsumerGroup(group_id="test-group")

        gen1 = group.increment_generation()
        assert gen1 == 1
        assert group.generation_id == 1

        gen2 = group.increment_generation()
        assert gen2 == 2
        assert group.generation_id == 2

    def test_subscribed_topics_update(self):
        """Test that subscribed topics are updated when members join/leave."""
        group = ConsumerGroup(group_id="test-group")
        member1 = ConsumerMember.create("c1", "test-group", ["topic-a"])
        member2 = ConsumerMember.create("c2", "test-group", ["topic-b"])

        group.add_member(member1)
        assert "topic-a" in group.subscribed_topics

        group.add_member(member2)
        assert "topic-a" in group.subscribed_topics
        assert "topic-b" in group.subscribed_topics

        group.remove_member(member1.member_id)
        assert "topic-a" not in group.subscribed_topics
        assert "topic-b" in group.subscribed_topics

    def test_to_dict(self):
        """Test converting group to dictionary."""
        group = ConsumerGroup(group_id="test-group")
        member = ConsumerMember.create("c1", "test-group", ["topic-a"])
        group.add_member(member)
        group.increment_generation()

        data = group.to_dict()

        assert data['group_id'] == "test-group"
        assert data['state'] == "empty"  # GroupState.EMPTY.value
        assert data['generation_id'] == 1
        assert data['member_count'] == 1
        assert len(data['members']) == 1


class TestPartitionAssignor:
    """Test PartitionAssignor."""

    def test_range_assignment_even_distribution(self):
        """Test range assignment with even partition distribution."""
        assignor = PartitionAssignor(strategy="range")
        members = ["member-a", "member-b"]
        topic_partitions = {"topic-1": 4}

        assignments = assignor.assign(members, topic_partitions)

        assert assignments["member-a"]["topic-1"] == [0, 1]
        assert assignments["member-b"]["topic-1"] == [2, 3]

    def test_range_assignment_uneven_distribution(self):
        """Test range assignment with uneven partition distribution."""
        assignor = PartitionAssignor(strategy="range")
        members = ["member-a", "member-b"]
        topic_partitions = {"topic-1": 5}

        assignments = assignor.assign(members, topic_partitions)

        # First consumer gets extra partition (contiguous range)
        # 5 partitions / 2 consumers = 2 each, with 1 extra for first consumer
        assert assignments["member-a"]["topic-1"] == [0, 1, 2]
        assert assignments["member-b"]["topic-1"] == [3, 4]

    def test_range_assignment_more_consumers_than_partitions(self):
        """Test range assignment when consumers > partitions."""
        assignor = PartitionAssignor(strategy="range")
        members = ["member-a", "member-b", "member-c"]
        topic_partitions = {"topic-1": 2}

        assignments = assignor.assign(members, topic_partitions)

        assert assignments["member-a"]["topic-1"] == [0]
        assert assignments["member-b"]["topic-1"] == [1]
        assert assignments["member-c"]["topic-1"] == []

    def test_range_assignment_multiple_topics(self):
        """Test range assignment with multiple topics."""
        assignor = PartitionAssignor(strategy="range")
        members = ["member-a", "member-b"]
        topic_partitions = {"topic-1": 2, "topic-2": 4}

        assignments = assignor.assign(members, topic_partitions)

        assert assignments["member-a"]["topic-1"] == [0]
        assert assignments["member-b"]["topic-1"] == [1]
        assert assignments["member-a"]["topic-2"] == [0, 1]
        assert assignments["member-b"]["topic-2"] == [2, 3]

    def test_roundrobin_assignment(self):
        """Test round-robin assignment."""
        assignor = PartitionAssignor(strategy="roundrobin")
        members = ["member-a", "member-b"]
        topic_partitions = {"topic-1": 4}

        assignments = assignor.assign(members, topic_partitions)

        # Round-robin: 0->a, 1->b, 2->a, 3->b
        assert 0 in assignments["member-a"]["topic-1"]
        assert 2 in assignments["member-a"]["topic-1"]
        assert 1 in assignments["member-b"]["topic-1"]
        assert 3 in assignments["member-b"]["topic-1"]

    def test_roundrobin_multiple_topics(self):
        """Test round-robin with multiple topics."""
        assignor = PartitionAssignor(strategy="roundrobin")
        members = ["member-a", "member-b"]
        topic_partitions = {"topic-1": 2, "topic-2": 2}

        assignments = assignor.assign(members, topic_partitions)

        # All partitions should be distributed
        total_a = len(assignments["member-a"].get("topic-1", [])) + \
                  len(assignments["member-a"].get("topic-2", []))
        total_b = len(assignments["member-b"].get("topic-1", [])) + \
                  len(assignments["member-b"].get("topic-2", []))

        assert total_a == 2
        assert total_b == 2

    def test_empty_members(self):
        """Test assignment with no members."""
        assignor = PartitionAssignor(strategy="range")
        assignments = assignor.assign([], {"topic-1": 4})

        assert assignments == {}

    def test_empty_partitions(self):
        """Test assignment with no partitions."""
        assignor = PartitionAssignor(strategy="range")
        members = ["member-a"]
        assignments = assignor.assign(members, {"topic-1": 0})

        assert "member-a" in assignments

    def test_get_assignor_factory(self):
        """Test get_assignor factory function."""
        range_assignor = get_assignor("range")
        assert range_assignor.strategy == "range"

        rr_assignor = get_assignor("roundrobin")
        assert rr_assignor.strategy == "roundrobin"


class TestGroupManager:
    """Test GroupManager."""

    def test_create_group(self):
        """Test creating a new group."""
        manager = GroupManager()
        group = manager.get_or_create_group("test-group")

        assert group.group_id == "test-group"
        assert group.state == GroupState.EMPTY

    def test_get_existing_group(self):
        """Test getting an existing group."""
        manager = GroupManager()
        group1 = manager.get_or_create_group("test-group")
        group2 = manager.get_or_create_group("test-group")

        assert group1 is group2

    def test_add_member(self):
        """Test adding a member to a group."""
        manager = GroupManager()
        member = manager.add_member("test-group", "consumer-1", ["topic-a"])

        assert member.consumer_id == "consumer-1"

        group = manager.get_group("test-group")
        assert group.state == GroupState.PREPARING_REBALANCE

    def test_remove_member(self):
        """Test removing a member from a group."""
        manager = GroupManager()
        member = manager.add_member("test-group", "consumer-1", ["topic-a"])

        removed = manager.remove_member("test-group", member.member_id)

        assert removed.member_id == member.member_id
        group = manager.get_group("test-group")
        assert group.is_empty()
        assert group.state == GroupState.EMPTY

    def test_update_heartbeat(self):
        """Test updating member heartbeat."""
        manager = GroupManager()
        member = manager.add_member("test-group", "consumer-1", ["topic-a"])
        old_hb = member.last_heartbeat

        time.sleep(0.01)
        result = manager.update_heartbeat("test-group", member.member_id)

        assert result is True
        assert member.last_heartbeat > old_hb

    def test_update_heartbeat_nonexistent_member(self):
        """Test updating heartbeat for non-existent member."""
        manager = GroupManager()
        result = manager.update_heartbeat("test-group", "nonexistent")

        assert result is False

    def test_start_rebalance(self):
        """Test starting a rebalance."""
        manager = GroupManager()
        manager.add_member("test-group", "consumer-1", ["topic-a"])

        gen = manager.start_rebalance("test-group")

        # Generation starts at 0 and is incremented to 1 when rebalance starts
        assert gen == 1
        group = manager.get_group("test-group")
        assert group.state == GroupState.PREPARING_REBALANCE

    def test_complete_rebalance(self):
        """Test completing a rebalance."""
        manager = GroupManager()
        member = manager.add_member("test-group", "consumer-1", ["topic-a"])

        assignments = {
            member.member_id: {"topic-a": [0, 1, 2]}
        }

        manager.complete_rebalance("test-group", assignments)

        group = manager.get_group("test-group")
        assert group.state == GroupState.STABLE
        assert member.assigned_partitions == {"topic-a": [0, 1, 2]}

    def test_list_groups(self):
        """Test listing all groups."""
        manager = GroupManager()
        manager.add_member("group-1", "c1", ["t1"])
        manager.add_member("group-2", "c2", ["t2"])

        groups = manager.list_groups()

        assert len(groups) == 2
        group_ids = [g['group_id'] for g in groups]
        assert "group-1" in group_ids
        assert "group-2" in group_ids

    def test_delete_group(self):
        """Test deleting a group."""
        manager = GroupManager()
        manager.add_member("test-group", "c1", ["t1"])

        result = manager.delete_group("test-group")

        assert result is True
        assert manager.get_group("test-group") is None

    def test_delete_nonexistent_group(self):
        """Test deleting a non-existent group."""
        manager = GroupManager()
        result = manager.delete_group("nonexistent")

        assert result is False

    def test_get_group_details(self):
        """Test getting group details."""
        manager = GroupManager()
        member = manager.add_member("test-group", "consumer-1", ["topic-a"])

        details = manager.get_group_details("test-group")

        assert details['group_id'] == "test-group"
        assert len(details['members']) == 1

    def test_thread_safety(self):
        """Test thread safety of group manager operations."""
        manager = GroupManager()
        errors = []
        member_ids = []

        def add_members():
            try:
                for i in range(10):
                    member = manager.add_member("test-group", f"consumer-{threading.current_thread().name}-{i}", ["t1"])
                    member_ids.append(member.member_id)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=add_members, name=f"t{i}") for i in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(errors) == 0
        group = manager.get_group("test-group")
        assert len(group.members) == 50  # 5 threads * 10 members each


class TestHeartbeatMonitor:
    """Test HeartbeatMonitor."""

    def test_monitor_start_stop(self):
        """Test starting and stopping the monitor."""
        monitor = HeartbeatMonitor(session_timeout_ms=5000, check_interval_s=0.1)
        manager = GroupManager()

        monitor.start(manager)
        assert monitor.is_running()

        monitor.stop()
        time.sleep(0.2)  # Give thread time to stop
        assert not monitor.is_running()

    def test_expiration_callback(self):
        """Test that expiration callback is called for expired members."""
        monitor = HeartbeatMonitor(session_timeout_ms=100, check_interval_s=0.05)
        manager = GroupManager()
        expired_members = []

        def on_expired(group_id, member_id):
            expired_members.append((group_id, member_id))

        monitor.set_expiration_callback(on_expired)

        # Add member with old heartbeat
        member = manager.add_member("test-group", "consumer-1", ["topic-a"])
        member.last_heartbeat = time.time() - 1  # 1 second ago (> 100ms timeout)

        monitor.start(manager)
        time.sleep(0.2)  # Wait for check
        monitor.stop()

        assert len(expired_members) == 1
        assert expired_members[0][0] == "test-group"
        assert expired_members[0][1] == member.member_id

    def test_healthy_member_not_expired(self):
        """Test that healthy members are not expired."""
        monitor = HeartbeatMonitor(session_timeout_ms=5000, check_interval_s=0.05)
        manager = GroupManager()
        expired_members = []

        def on_expired(group_id, member_id):
            expired_members.append((group_id, member_id))

        monitor.set_expiration_callback(on_expired)

        # Add member with fresh heartbeat
        member = manager.add_member("test-group", "consumer-1", ["topic-a"])
        member.update_heartbeat()

        monitor.start(manager)
        time.sleep(0.2)
        monitor.stop()

        assert len(expired_members) == 0
        # Member should still exist
        assert manager.get_member("test-group", member.member_id) is not None


class TestGroupState:
    """Test GroupState enum."""

    def test_state_values(self):
        """Test group state values."""
        assert GroupState.EMPTY.value == "empty"
        assert GroupState.PREPARING_REBALANCE.value == "preparing_rebalance"
        assert GroupState.COMPLETING_REBALANCE.value == "completing_rebalance"
        assert GroupState.STABLE.value == "stable"
        assert GroupState.DEAD.value == "dead"


class TestResponseModels:
    """Test response models."""

    def test_join_group_response(self):
        """Test JoinGroupResponse model."""
        response = JoinGroupResponse(
            member_id="member-1",
            generation_id=1,
            leader_id="member-1",
            members=["member-1", "member-2"]
        )

        assert response.member_id == "member-1"
        assert response.generation_id == 1
        assert response.leader_id == "member-1"
        assert len(response.members) == 2

    def test_sync_group_response(self):
        """Test SyncGroupResponse model."""
        response = SyncGroupResponse(
            assignment={"topic-1": [0, 1]},
            generation_id=1
        )

        assert response.assignment == {"topic-1": [0, 1]}
        assert response.generation_id == 1

    def test_heartbeat_response(self):
        """Test HeartbeatResponse model."""
        response = HeartbeatResponse(status="ok", generation_id=1)
        assert response.status == "ok"

        rebalance_response = HeartbeatResponse(status="rebalance", generation_id=2)
        assert rebalance_response.status == "rebalance"
        assert rebalance_response.generation_id == 2
