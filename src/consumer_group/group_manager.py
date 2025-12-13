"""Consumer Group Manager - manages group membership and state."""

import threading
from typing import Dict, List, Optional, Any
from src.consumer_group.models import (
    ConsumerGroup,
    ConsumerMember,
    GroupState
)
from src.utils.logger import broker_logger


class GroupManager:
    """Manages consumer group membership and state transitions."""

    def __init__(self):
        """Initialize group manager."""
        self.groups: Dict[str, ConsumerGroup] = {}
        self.lock = threading.RLock()

    def get_or_create_group(self, group_id: str) -> ConsumerGroup:
        """Get existing group or create a new one.

        Args:
            group_id: Consumer group ID

        Returns:
            ConsumerGroup instance
        """
        with self.lock:
            if group_id not in self.groups:
                self.groups[group_id] = ConsumerGroup(group_id=group_id)
                broker_logger.info(f"Created new consumer group: {group_id}")
            return self.groups[group_id]

    def get_group(self, group_id: str) -> Optional[ConsumerGroup]:
        """Get a group by ID.

        Args:
            group_id: Consumer group ID

        Returns:
            ConsumerGroup or None
        """
        with self.lock:
            return self.groups.get(group_id)

    def get_all_groups(self) -> List[ConsumerGroup]:
        """Get all consumer groups.

        Returns:
            List of all groups
        """
        with self.lock:
            return list(self.groups.values())

    def add_member(self, group_id: str, consumer_id: str,
                   topics: List[str]) -> ConsumerMember:
        """Add a member to a group.

        Args:
            group_id: Consumer group ID
            consumer_id: Client-provided consumer ID
            topics: Topics to subscribe to

        Returns:
            The created ConsumerMember
        """
        with self.lock:
            group = self.get_or_create_group(group_id)

            # Create new member
            member = ConsumerMember.create(consumer_id, group_id, topics)
            group.add_member(member)

            # Trigger state transition
            if group.state == GroupState.EMPTY:
                group.state = GroupState.PREPARING_REBALANCE
            elif group.state == GroupState.STABLE:
                group.state = GroupState.PREPARING_REBALANCE

            broker_logger.info(
                f"Added member {member.member_id} to group {group_id}. "
                f"Group state: {group.state.value}"
            )

            return member

    def remove_member(self, group_id: str, member_id: str) -> Optional[ConsumerMember]:
        """Remove a member from a group.

        Args:
            group_id: Consumer group ID
            member_id: Member ID to remove

        Returns:
            Removed member or None
        """
        with self.lock:
            group = self.get_group(group_id)
            if not group:
                return None

            member = group.remove_member(member_id)
            if member:
                broker_logger.info(
                    f"Removed member {member_id} from group {group_id}"
                )

                # Update group state
                if group.is_empty():
                    group.state = GroupState.EMPTY
                elif group.state == GroupState.STABLE:
                    group.state = GroupState.PREPARING_REBALANCE

            return member

    def get_member(self, group_id: str, member_id: str) -> Optional[ConsumerMember]:
        """Get a member from a group.

        Args:
            group_id: Consumer group ID
            member_id: Member ID

        Returns:
            ConsumerMember or None
        """
        with self.lock:
            group = self.get_group(group_id)
            if not group:
                return None
            return group.get_member(member_id)

    def update_heartbeat(self, group_id: str, member_id: str) -> bool:
        """Update heartbeat for a member.

        Args:
            group_id: Consumer group ID
            member_id: Member ID

        Returns:
            True if successful, False if member not found
        """
        with self.lock:
            member = self.get_member(group_id, member_id)
            if member:
                member.update_heartbeat()
                return True
            return False

    def start_rebalance(self, group_id: str) -> int:
        """Start a rebalance for a group.

        Args:
            group_id: Consumer group ID

        Returns:
            New generation ID
        """
        with self.lock:
            group = self.get_group(group_id)
            if not group:
                return 0

            group.state = GroupState.PREPARING_REBALANCE
            generation = group.increment_generation()

            # Update generation for all members
            for member in group.members.values():
                member.generation_id = generation
                member.assigned_partitions = {}  # Clear assignments

            broker_logger.info(
                f"Started rebalance for group {group_id}, generation {generation}"
            )

            return generation

    def complete_rebalance(self, group_id: str,
                          assignments: Dict[str, Dict[str, List[int]]]) -> None:
        """Complete a rebalance with the given assignments.

        Args:
            group_id: Consumer group ID
            assignments: member_id -> topic -> [partitions]
        """
        with self.lock:
            group = self.get_group(group_id)
            if not group:
                return

            # Apply assignments to members
            for member_id, member_assignment in assignments.items():
                member = group.get_member(member_id)
                if member:
                    member.assigned_partitions = member_assignment

            group.state = GroupState.STABLE

            broker_logger.info(
                f"Completed rebalance for group {group_id}. "
                f"Assignments: {assignments}"
            )

    def get_group_state(self, group_id: str) -> Optional[GroupState]:
        """Get the current state of a group.

        Args:
            group_id: Consumer group ID

        Returns:
            GroupState or None
        """
        with self.lock:
            group = self.get_group(group_id)
            return group.state if group else None

    def should_rebalance(self, group_id: str) -> bool:
        """Check if a group should rebalance.

        Args:
            group_id: Consumer group ID

        Returns:
            True if group is in PREPARING_REBALANCE state
        """
        with self.lock:
            group = self.get_group(group_id)
            if not group:
                return False
            return group.state == GroupState.PREPARING_REBALANCE

    def delete_group(self, group_id: str) -> bool:
        """Delete a consumer group.

        Args:
            group_id: Consumer group ID

        Returns:
            True if deleted, False if not found
        """
        with self.lock:
            if group_id in self.groups:
                del self.groups[group_id]
                broker_logger.info(f"Deleted consumer group: {group_id}")
                return True
            return False

    def list_groups(self) -> List[Dict[str, Any]]:
        """List all groups with summary info.

        Returns:
            List of group summaries
        """
        with self.lock:
            return [
                {
                    'group_id': group.group_id,
                    'state': group.state.value,
                    'member_count': len(group.members),
                    'generation_id': group.generation_id
                }
                for group in self.groups.values()
            ]

    def get_group_details(self, group_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed information about a group.

        Args:
            group_id: Consumer group ID

        Returns:
            Group details dict or None
        """
        with self.lock:
            group = self.get_group(group_id)
            if not group:
                return None
            return group.to_dict()
