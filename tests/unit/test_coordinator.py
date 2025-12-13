"""Unit tests for Consumer Group Coordinator."""

import pytest
import time
from unittest.mock import Mock, patch, MagicMock

from src.consumer_group.coordinator import ConsumerGroupCoordinator
from src.consumer_group.models import GroupState
from config.consumer_group_config import ConsumerGroupConfig


@pytest.fixture
def coordinator_config():
    """Create a test coordinator config."""
    config = ConsumerGroupConfig()
    config.session_timeout_ms = 5000  # Shorter timeout for tests
    config.heartbeat_interval_ms = 1000
    config.broker_urls = ["http://localhost:5001"]
    return config


@pytest.fixture
def coordinator(coordinator_config):
    """Create a test coordinator."""
    coord = ConsumerGroupCoordinator(coordinator_config)
    yield coord
    coord.stop()


class TestCoordinatorJoinGroup:
    """Test coordinator join group handling."""

    def test_join_group_creates_group(self, coordinator):
        """Test that joining a non-existent group creates it."""
        response = coordinator.handle_join_group(
            group_id="test-group",
            consumer_id="consumer-1",
            topics=["topic-a"]
        )

        assert response.member_id.startswith("consumer-1-")
        assert response.generation_id >= 1
        assert response.leader_id == response.member_id  # First member is leader

    def test_join_group_multiple_members(self, coordinator):
        """Test multiple members joining a group."""
        response1 = coordinator.handle_join_group(
            "test-group", "consumer-1", ["topic-a"]
        )
        response2 = coordinator.handle_join_group(
            "test-group", "consumer-2", ["topic-a"]
        )

        # Both should have valid member IDs
        assert response1.member_id != response2.member_id

        # Leader should be first member
        assert response1.leader_id == response1.member_id
        # Second response may have different leader if rebalance happened
        # but should have valid leader
        assert response2.leader_id is not None

        # Both should see all members
        assert len(response2.members) == 2

    def test_join_triggers_pending_assignment(self, coordinator):
        """Test that join triggers partition assignment calculation."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 3}):
            coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])

        # Should have pending assignments
        assert "test-group" in coordinator.pending_assignments
        assignments = coordinator.pending_assignments["test-group"]
        assert len(assignments) == 1  # One member


class TestCoordinatorSyncGroup:
    """Test coordinator sync group handling."""

    def test_sync_returns_assignment(self, coordinator):
        """Test that sync returns partition assignment."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 3}):
            join_response = coordinator.handle_join_group(
                "test-group", "consumer-1", ["topic-a"]
            )

            sync_response = coordinator.handle_sync_group(
                group_id="test-group",
                member_id=join_response.member_id,
                generation_id=join_response.generation_id
            )

        assert "topic-a" in sync_response.assignment
        assert sync_response.assignment["topic-a"] == [0, 1, 2]

    def test_sync_unknown_group(self, coordinator):
        """Test sync for unknown group returns empty assignment."""
        response = coordinator.handle_sync_group(
            group_id="nonexistent",
            member_id="member-1",
            generation_id=1
        )

        assert response.assignment == {}
        assert response.generation_id == 0

    def test_sync_unknown_member(self, coordinator):
        """Test sync for unknown member returns empty assignment."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 3}):
            coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])

            response = coordinator.handle_sync_group(
                group_id="test-group",
                member_id="nonexistent-member",
                generation_id=1
            )

        assert response.assignment == {}

    def test_sync_completes_rebalance_when_all_synced(self, coordinator):
        """Test that rebalance completes when all members sync."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 4}):
            join1 = coordinator.handle_join_group("test-group", "c1", ["topic-a"])
            join2 = coordinator.handle_join_group("test-group", "c2", ["topic-a"])

            # Use the latest generation from join2
            coordinator.handle_sync_group("test-group", join1.member_id, join2.generation_id)
            coordinator.handle_sync_group("test-group", join2.member_id, join2.generation_id)

        # After all sync, group should be stable
        group = coordinator.get_group("test-group")
        assert group['state'] == 'stable'


class TestCoordinatorHeartbeat:
    """Test coordinator heartbeat handling."""

    def test_heartbeat_ok(self, coordinator):
        """Test normal heartbeat returns ok."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 1}):
            join = coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])
            coordinator.handle_sync_group("test-group", join.member_id, join.generation_id)

            response = coordinator.handle_heartbeat(
                "test-group", join.member_id, join.generation_id
            )

        assert response.status == "ok"

    def test_heartbeat_unknown_group(self, coordinator):
        """Test heartbeat for unknown group."""
        response = coordinator.handle_heartbeat(
            "nonexistent", "member-1", 1
        )

        assert response.status == "unknown_group"

    def test_heartbeat_unknown_member(self, coordinator):
        """Test heartbeat for unknown member."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 1}):
            coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])

            response = coordinator.handle_heartbeat(
                "test-group", "nonexistent-member", 1
            )

        assert response.status == "unknown_member"

    def test_heartbeat_during_rebalance(self, coordinator):
        """Test heartbeat during rebalance returns rebalance status."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 1}):
            join = coordinator.handle_join_group("test-group", "c1", ["topic-a"])

            # Don't sync - group stays in preparing_rebalance state
            response = coordinator.handle_heartbeat(
                "test-group", join.member_id, join.generation_id
            )

        assert response.status == "rebalance"


class TestCoordinatorLeaveGroup:
    """Test coordinator leave group handling."""

    def test_leave_group(self, coordinator):
        """Test member leaving group."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 1}):
            join = coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])

            result = coordinator.handle_leave_group("test-group", join.member_id)

        assert result['status'] == 'ok'

    def test_leave_unknown_member(self, coordinator):
        """Test leaving with unknown member."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 1}):
            coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])

            result = coordinator.handle_leave_group("test-group", "nonexistent")

        assert result['status'] == 'unknown_member'

    def test_leave_last_member_deletes_group(self, coordinator):
        """Test that leaving as last member deletes the group."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 1}):
            join = coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])
            coordinator.handle_leave_group("test-group", join.member_id)

        # Group should be deleted
        assert coordinator.get_group("test-group") is None

    def test_leave_triggers_rebalance(self, coordinator):
        """Test that leaving triggers rebalance for remaining members."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 4}):
            join1 = coordinator.handle_join_group("test-group", "c1", ["topic-a"])
            join2 = coordinator.handle_join_group("test-group", "c2", ["topic-a"])

            # Complete initial sync
            coordinator.handle_sync_group("test-group", join1.member_id, join2.generation_id)
            coordinator.handle_sync_group("test-group", join2.member_id, join2.generation_id)

            # Now leave
            coordinator.handle_leave_group("test-group", join1.member_id)

        # Remaining member should trigger rebalance
        group = coordinator.get_group("test-group")
        assert group['state'] == 'preparing_rebalance'


class TestCoordinatorDeleteGroup:
    """Test coordinator delete group handling."""

    def test_delete_group(self, coordinator):
        """Test deleting a group."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 1}):
            coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])

            result = coordinator.delete_group("test-group")

        assert result['status'] == 'ok'
        assert coordinator.get_group("test-group") is None

    def test_delete_nonexistent_group(self, coordinator):
        """Test deleting a non-existent group."""
        result = coordinator.delete_group("nonexistent")

        assert result['status'] == 'not_found'


class TestCoordinatorListGroups:
    """Test coordinator list groups functionality."""

    def test_list_empty(self, coordinator):
        """Test listing when no groups exist."""
        groups = coordinator.list_groups()
        assert groups == []

    def test_list_groups(self, coordinator):
        """Test listing multiple groups."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 1}):
            coordinator.handle_join_group("group-1", "c1", ["topic-a"])
            coordinator.handle_join_group("group-2", "c2", ["topic-a"])

            groups = coordinator.list_groups()

        assert len(groups) == 2
        group_ids = [g['group_id'] for g in groups]
        assert "group-1" in group_ids
        assert "group-2" in group_ids


class TestCoordinatorGetGroup:
    """Test coordinator get group details."""

    def test_get_group(self, coordinator):
        """Test getting group details."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 3}):
            join = coordinator.handle_join_group("test-group", "consumer-1", ["topic-a"])
            coordinator.handle_sync_group("test-group", join.member_id, join.generation_id)

            group = coordinator.get_group("test-group")

        assert group is not None
        assert group['group_id'] == "test-group"
        assert group['member_count'] == 1

    def test_get_nonexistent_group(self, coordinator):
        """Test getting non-existent group."""
        group = coordinator.get_group("nonexistent")
        assert group is None


class TestCoordinatorPartitionAssignment:
    """Test partition assignment scenarios."""

    def test_single_consumer_gets_all_partitions(self, coordinator):
        """Test single consumer gets all partitions."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 5}):
            join = coordinator.handle_join_group("test-group", "c1", ["topic-a"])
            sync = coordinator.handle_sync_group(
                "test-group", join.member_id, join.generation_id
            )

        assert len(sync.assignment["topic-a"]) == 5

    def test_partitions_distributed_among_consumers(self, coordinator):
        """Test partitions are distributed among multiple consumers."""
        with patch.object(coordinator, '_get_topic_partitions', return_value={'topic-a': 6}):
            join1 = coordinator.handle_join_group("test-group", "c1", ["topic-a"])
            join2 = coordinator.handle_join_group("test-group", "c2", ["topic-a"])

            # Use latest generation
            sync1 = coordinator.handle_sync_group(
                "test-group", join1.member_id, join2.generation_id
            )
            sync2 = coordinator.handle_sync_group(
                "test-group", join2.member_id, join2.generation_id
            )

        # Each should get 3 partitions
        total_partitions = len(sync1.assignment.get("topic-a", [])) + \
                          len(sync2.assignment.get("topic-a", []))
        assert total_partitions == 6

    def test_assignment_with_multiple_topics(self, coordinator):
        """Test assignment with multiple topics."""
        with patch.object(coordinator, '_get_topic_partitions',
                         return_value={'topic-a': 2, 'topic-b': 2}):
            join = coordinator.handle_join_group(
                "test-group", "c1", ["topic-a", "topic-b"]
            )
            sync = coordinator.handle_sync_group(
                "test-group", join.member_id, join.generation_id
            )

        assert "topic-a" in sync.assignment
        assert "topic-b" in sync.assignment


class TestCoordinatorStartStop:
    """Test coordinator lifecycle."""

    def test_start_stop(self, coordinator_config):
        """Test coordinator start and stop."""
        coord = ConsumerGroupCoordinator(coordinator_config)

        coord.start()
        assert coord.heartbeat_monitor.is_running()

        coord.stop()
        # Give some time for thread to stop
        time.sleep(0.2)
        assert not coord.heartbeat_monitor.is_running()


class TestCoordinatorMemberExpiration:
    """Test member expiration handling."""

    def test_expired_member_triggers_rebalance(self, coordinator_config):
        """Test that expired member triggers rebalance."""
        # Use very short timeout for test
        coordinator_config.session_timeout_ms = 100
        coord = ConsumerGroupCoordinator(coordinator_config)

        with patch.object(coord, '_get_topic_partitions', return_value={'topic-a': 4}):
            join1 = coord.handle_join_group("test-group", "c1", ["topic-a"])
            join2 = coord.handle_join_group("test-group", "c2", ["topic-a"])

            # Complete sync
            coord.handle_sync_group("test-group", join1.member_id, join2.generation_id)
            coord.handle_sync_group("test-group", join2.member_id, join2.generation_id)

            # Manually expire member 1's heartbeat
            group = coord.group_manager.get_group("test-group")
            member1 = group.get_member(join1.member_id)
            member1.last_heartbeat = time.time() - 1  # 1 second ago

            # Simulate expiration callback
            coord._on_member_expired("test-group", join1.member_id)

        # Check that rebalance was triggered
        group = coord.get_group("test-group")
        assert group['state'] == 'preparing_rebalance'

        coord.stop()
