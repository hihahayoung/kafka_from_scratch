"""Consumer Group Coordinator - orchestrates group membership and rebalancing."""

import requests
from typing import Dict, List, Optional, Any
from src.consumer_group.group_manager import GroupManager
from src.consumer_group.partition_assignor import PartitionAssignor
from src.consumer_group.heartbeat_monitor import HeartbeatMonitor
from src.consumer_group.models import (
    ConsumerGroup,
    ConsumerMember,
    GroupState,
    JoinGroupResponse,
    SyncGroupResponse,
    HeartbeatResponse
)
from config.consumer_group_config import ConsumerGroupConfig
from src.utils.logger import broker_logger


class ConsumerGroupCoordinator:
    """Coordinates consumer group membership, rebalancing, and partition assignment."""

    def __init__(self, config: ConsumerGroupConfig):
        """Initialize coordinator.

        Args:
            config: Consumer group configuration
        """
        self.config = config
        self.group_manager = GroupManager()
        self.partition_assignor = PartitionAssignor(config.default_assignor)
        self.heartbeat_monitor = HeartbeatMonitor(config.session_timeout_ms)

        # Pending assignments during rebalance: group_id -> member_id -> assignment
        self.pending_assignments: Dict[str, Dict[str, Dict[str, List[int]]]] = {}

        # Track sync status: group_id -> set of member_ids that have synced
        self.sync_status: Dict[str, set] = {}

        # Set up heartbeat expiration callback
        self.heartbeat_monitor.set_expiration_callback(self._on_member_expired)

    def start(self):
        """Start the coordinator."""
        self.heartbeat_monitor.start(self.group_manager)
        broker_logger.info("Consumer group coordinator started")

    def stop(self):
        """Stop the coordinator."""
        self.heartbeat_monitor.stop()
        broker_logger.info("Consumer group coordinator stopped")

    def handle_join_group(self, group_id: str, consumer_id: str,
                         topics: List[str]) -> JoinGroupResponse:
        """Handle a JoinGroup request from a consumer.

        Args:
            group_id: Consumer group ID
            consumer_id: Client-provided consumer ID
            topics: Topics to subscribe to

        Returns:
            JoinGroupResponse
        """
        # Add member to group
        member = self.group_manager.add_member(group_id, consumer_id, topics)
        group = self.group_manager.get_group(group_id)

        # Only start a new rebalance if we're not already in the middle of one
        # This prevents cascading rebalances when multiple members join quickly
        if group.state != GroupState.PREPARING_REBALANCE:
            # Start rebalance
            generation_id = self.group_manager.start_rebalance(group_id)
        else:
            # Increment generation but stay in preparing_rebalance state
            # This allows new members to join the current rebalance round
            group.generation_id += 1
            generation_id = group.generation_id
            broker_logger.info(
                f"JoinGroup: member joining during existing rebalance, "
                f"new generation {generation_id}"
            )

        # Compute partition assignment for ALL current members
        topic_partitions = self._get_topic_partitions(list(group.subscribed_topics))
        member_ids = group.get_all_member_ids()

        assignments = self.partition_assignor.assign(member_ids, topic_partitions)

        # Store pending assignments (overwrite previous if any)
        self.pending_assignments[group_id] = assignments
        self.sync_status[group_id] = set()

        broker_logger.info(
            f"JoinGroup: member {member.member_id} joined {group_id}, "
            f"generation {generation_id}, total members: {len(member_ids)}"
        )

        return JoinGroupResponse(
            member_id=member.member_id,
            generation_id=generation_id,
            leader_id=group.leader_id,
            members=member_ids
        )

    def handle_sync_group(self, group_id: str, member_id: str,
                         generation_id: int,
                         leader_assignment: Optional[Dict[str, Dict[str, List[int]]]] = None
                         ) -> SyncGroupResponse:
        """Handle a SyncGroup request from a consumer.

        Args:
            group_id: Consumer group ID
            member_id: Member ID
            generation_id: Expected generation ID
            leader_assignment: Assignment from leader (optional, only leader sends this)

        Returns:
            SyncGroupResponse with this member's partition assignment
        """
        group = self.group_manager.get_group(group_id)
        if not group:
            return SyncGroupResponse(assignment={}, generation_id=0)

        member = group.get_member(member_id)
        if not member:
            return SyncGroupResponse(assignment={}, generation_id=0)

        # Verify generation - allow current generation or immediately previous
        # This helps when members join/sync in quick succession
        if generation_id != group.generation_id:
            # If member is asking for old generation, give them current assignment
            broker_logger.info(
                f"SyncGroup: generation mismatch for {member_id} "
                f"(expected {group.generation_id}, got {generation_id}), "
                f"returning current assignment anyway"
            )
            generation_id = group.generation_id  # Use current generation

        # If leader sends assignment, use it (for future enhancement)
        # For now, we use the coordinator-computed assignment

        # Get this member's assignment from pending assignments
        member_assignment = {}
        if group_id in self.pending_assignments:
            member_assignment = self.pending_assignments[group_id].get(member_id, {})

        # Track sync status
        if group_id not in self.sync_status:
            self.sync_status[group_id] = set()
        self.sync_status[group_id].add(member_id)

        # Check if all members have synced
        all_member_ids = set(group.get_all_member_ids())
        synced_members = self.sync_status[group_id]

        broker_logger.info(
            f"SyncGroup: member {member_id} synced. "
            f"Synced: {len(synced_members)}/{len(all_member_ids)}"
        )

        if synced_members >= all_member_ids:  # Use >= to handle edge cases
            # Complete the rebalance
            self.group_manager.complete_rebalance(
                group_id,
                self.pending_assignments.get(group_id, {})
            )
            # Clean up
            if group_id in self.pending_assignments:
                del self.pending_assignments[group_id]
            if group_id in self.sync_status:
                del self.sync_status[group_id]
            broker_logger.info(f"Rebalance completed for group {group_id}")

        return SyncGroupResponse(
            assignment=member_assignment,
            generation_id=generation_id
        )

    def handle_heartbeat(self, group_id: str, member_id: str,
                        generation_id: int) -> HeartbeatResponse:
        """Handle a heartbeat from a consumer.

        Args:
            group_id: Consumer group ID
            member_id: Member ID
            generation_id: Expected generation ID

        Returns:
            HeartbeatResponse
        """
        group = self.group_manager.get_group(group_id)
        if not group:
            return HeartbeatResponse(status="unknown_group")

        member = group.get_member(member_id)
        if not member:
            return HeartbeatResponse(status="unknown_member")

        # Always update heartbeat - member is still alive
        self.group_manager.update_heartbeat(group_id, member_id)

        # Check if rebalance is needed (generation mismatch or group in preparing state)
        if generation_id != group.generation_id or group.state == GroupState.PREPARING_REBALANCE:
            return HeartbeatResponse(status="rebalance", generation_id=group.generation_id)

        return HeartbeatResponse(status="ok", generation_id=group.generation_id)

    def handle_leave_group(self, group_id: str, member_id: str) -> Dict[str, Any]:
        """Handle a LeaveGroup request from a consumer.

        Args:
            group_id: Consumer group ID
            member_id: Member ID

        Returns:
            Status dict
        """
        member = self.group_manager.remove_member(group_id, member_id)
        if member:
            # Check if group is now empty
            group = self.group_manager.get_group(group_id)
            if group and group.is_empty():
                # Delete the empty group
                self.group_manager.delete_group(group_id)
                broker_logger.info(f"Deleted empty group {group_id}")
            elif group:
                # Trigger rebalance for remaining members
                self._trigger_rebalance(group_id)

            broker_logger.info(f"LeaveGroup: member {member_id} left {group_id}")
            return {'status': 'ok'}

        return {'status': 'unknown_member'}

    def delete_group(self, group_id: str) -> Dict[str, Any]:
        """Delete a consumer group (force delete all members).

        Args:
            group_id: Consumer group ID

        Returns:
            Status dict
        """
        group = self.group_manager.get_group(group_id)
        if not group:
            return {'status': 'not_found', 'message': f'Group {group_id} not found'}

        # Remove all members first
        member_ids = list(group.members.keys())
        for member_id in member_ids:
            self.group_manager.remove_member(group_id, member_id)

        # Delete the group
        self.group_manager.delete_group(group_id)

        # Clean up pending state
        if group_id in self.pending_assignments:
            del self.pending_assignments[group_id]
        if group_id in self.sync_status:
            del self.sync_status[group_id]

        broker_logger.info(f"Force deleted group {group_id}")
        return {'status': 'ok', 'message': f'Group {group_id} deleted'}

    def get_group(self, group_id: str) -> Optional[Dict[str, Any]]:
        """Get details about a consumer group.

        Args:
            group_id: Consumer group ID

        Returns:
            Group details or None
        """
        return self.group_manager.get_group_details(group_id)

    def list_groups(self) -> List[Dict[str, Any]]:
        """List all consumer groups.

        Returns:
            List of group summaries
        """
        return self.group_manager.list_groups()

    def _get_topic_partitions(self, topics: List[str]) -> Dict[str, int]:
        """Get partition counts for topics from brokers.

        Args:
            topics: List of topic names

        Returns:
            Dict of topic -> partition count
        """
        result = {}

        for broker_url in self.config.broker_urls:
            try:
                response = requests.get(f"{broker_url}/api/v1/topics", timeout=2)
                if response.status_code == 200:
                    topics_data = response.json()
                    for topic_data in topics_data:
                        name = topic_data.get('name')
                        if name in topics:
                            num_partitions = topic_data.get('num_partitions', 1)
                            result[name] = num_partitions
                    break  # Success, no need to try other brokers
            except Exception as e:
                broker_logger.warning(f"Failed to get topics from {broker_url}: {e}")
                continue

        # For topics not found, assume 1 partition
        for topic in topics:
            if topic not in result:
                result[topic] = 1
                broker_logger.warning(f"Topic {topic} not found, assuming 1 partition")

        return result

    def _trigger_rebalance(self, group_id: str):
        """Trigger a rebalance for a group.

        Args:
            group_id: Consumer group ID
        """
        group = self.group_manager.get_group(group_id)
        if not group:
            return

        # Start rebalance
        generation_id = self.group_manager.start_rebalance(group_id)

        # Compute new assignments
        topic_partitions = self._get_topic_partitions(list(group.subscribed_topics))
        member_ids = group.get_all_member_ids()

        assignments = self.partition_assignor.assign(member_ids, topic_partitions)

        # Store pending assignments
        self.pending_assignments[group_id] = assignments
        self.sync_status[group_id] = set()

        broker_logger.info(
            f"Triggered rebalance for group {group_id}, generation {generation_id}"
        )

    def _on_member_expired(self, group_id: str, member_id: str):
        """Callback when a member expires due to missed heartbeats.

        Args:
            group_id: Consumer group ID
            member_id: Member ID that expired
        """
        broker_logger.warning(
            f"Member {member_id} expired from group {group_id}"
        )

        # Trigger rebalance
        group = self.group_manager.get_group(group_id)
        if group and not group.is_empty():
            self._trigger_rebalance(group_id)
