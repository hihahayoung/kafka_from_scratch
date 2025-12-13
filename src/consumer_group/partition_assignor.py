"""Partition assignment strategies for consumer groups."""

from typing import Dict, List
from src.utils.logger import broker_logger


class PartitionAssignor:
    """Assigns partitions to consumers in a group."""

    def __init__(self, strategy: str = "range"):
        """Initialize assignor.

        Args:
            strategy: Assignment strategy ("range" or "roundrobin")
        """
        self.strategy = strategy

    def assign(self, member_ids: List[str],
               topic_partitions: Dict[str, int]) -> Dict[str, Dict[str, List[int]]]:
        """Assign partitions to members.

        Args:
            member_ids: List of member IDs (sorted)
            topic_partitions: Dict of topic -> partition count

        Returns:
            Dict of member_id -> topic -> [partition_ids]
        """
        if self.strategy == "roundrobin":
            return self._assign_round_robin(member_ids, topic_partitions)
        else:
            return self._assign_range(member_ids, topic_partitions)

    def _assign_range(self, member_ids: List[str],
                     topic_partitions: Dict[str, int]) -> Dict[str, Dict[str, List[int]]]:
        """Range assignment strategy.

        For each topic, partitions are divided evenly among consumers.
        Consumer A gets partitions 0, 1, Consumer B gets 2, 3, etc.

        Args:
            member_ids: List of member IDs (sorted)
            topic_partitions: Dict of topic -> partition count

        Returns:
            Dict of member_id -> topic -> [partition_ids]
        """
        if not member_ids:
            return {}

        # Sort member IDs for consistent assignment
        sorted_members = sorted(member_ids)
        num_members = len(sorted_members)

        # Initialize assignment dict
        assignments: Dict[str, Dict[str, List[int]]] = {
            member_id: {} for member_id in sorted_members
        }

        # For each topic, assign partitions
        for topic, num_partitions in topic_partitions.items():
            if num_partitions == 0:
                continue

            # Calculate partitions per consumer
            partitions_per_consumer = num_partitions // num_members
            extra_partitions = num_partitions % num_members

            partition_idx = 0
            for i, member_id in enumerate(sorted_members):
                # Calculate how many partitions this consumer gets
                count = partitions_per_consumer
                if i < extra_partitions:
                    count += 1

                # Assign partitions
                if count > 0:
                    partitions = list(range(partition_idx, partition_idx + count))
                    assignments[member_id][topic] = partitions
                    partition_idx += count
                else:
                    assignments[member_id][topic] = []

        broker_logger.info(f"Range assignment completed: {assignments}")
        return assignments

    def _assign_round_robin(self, member_ids: List[str],
                           topic_partitions: Dict[str, int]) -> Dict[str, Dict[str, List[int]]]:
        """Round-robin assignment strategy.

        All topic-partitions are pooled together and assigned round-robin.

        Args:
            member_ids: List of member IDs (sorted)
            topic_partitions: Dict of topic -> partition count

        Returns:
            Dict of member_id -> topic -> [partition_ids]
        """
        if not member_ids:
            return {}

        # Sort member IDs for consistent assignment
        sorted_members = sorted(member_ids)
        num_members = len(sorted_members)

        # Initialize assignment dict
        assignments: Dict[str, Dict[str, List[int]]] = {
            member_id: {} for member_id in sorted_members
        }

        # Create list of all topic-partitions
        all_partitions = []
        for topic, num_partitions in sorted(topic_partitions.items()):
            for partition in range(num_partitions):
                all_partitions.append((topic, partition))

        # Assign round-robin
        for i, (topic, partition) in enumerate(all_partitions):
            member_id = sorted_members[i % num_members]
            if topic not in assignments[member_id]:
                assignments[member_id][topic] = []
            assignments[member_id][topic].append(partition)

        broker_logger.info(f"Round-robin assignment completed: {assignments}")
        return assignments


def get_assignor(strategy: str = "range") -> PartitionAssignor:
    """Get a partition assignor instance.

    Args:
        strategy: Assignment strategy

    Returns:
        PartitionAssignor instance
    """
    return PartitionAssignor(strategy)
