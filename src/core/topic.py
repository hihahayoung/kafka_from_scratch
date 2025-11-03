"""Topic management."""

import random
from typing import Dict, List, Optional, Tuple
from src.storage.partition import Partition
from src.utils.logger import storage_logger

class Topic:
    """Topic with multiple partitions."""

    def __init__(self, name: str, num_partitions: int = 1,
                 replication_factor: int = 3):
        """Initialize a topic.

        Args:
            name: Topic name
            num_partitions: Number of partitions
            replication_factor: Number of replicas per partition
        """
        self.name = name
        self.num_partitions = num_partitions
        self.replication_factor = replication_factor
        self.partitions: Dict[int, Partition] = {}
        self.partition_metadata: Dict[int, Dict] = {}

    def assign_partitions(self, broker_ids: List[int]) -> Dict[int, Dict]:
        """Assign partitions to brokers.

        Args:
            broker_ids: List of available broker IDs

        Returns:
            Dictionary of partition assignments
        """
        assignments = {}

        for partition_id in range(self.num_partitions):
            # Round-robin leader assignment
            leader_idx = partition_id % len(broker_ids)
            leader = broker_ids[leader_idx]

            # Select replicas (leader + followers)
            replica_brokers = broker_ids.copy()
            # Ensure leader is first
            replica_brokers.remove(leader)
            replica_brokers.insert(0, leader)
            # Take only the required number of replicas
            replicas = replica_brokers[:self.replication_factor]

            assignments[partition_id] = {
                'leader': leader,
                'replicas': replicas,
                'isr': replicas.copy()  # Initially all replicas are in sync (empty logs)
            }

        self.partition_metadata = assignments
        storage_logger.info(f"Topic {self.name} partition assignments: {assignments}")
        return assignments

    def create_partition(self, partition_id: int, data_dir: str,
                        broker_id: int) -> Optional[Partition]:
        """Create a partition on this broker.

        Args:
            partition_id: Partition ID
            data_dir: Data directory for this broker
            broker_id: This broker's ID

        Returns:
            Partition object if this broker hosts the partition, None otherwise
        """
        if partition_id not in self.partition_metadata:
            storage_logger.error(
                f"No metadata for partition {partition_id}. "
                f"Available partitions: {list(self.partition_metadata.keys())}"
            )
            return None

        metadata = self.partition_metadata[partition_id]

        # Check if this broker hosts this partition
        if broker_id not in metadata['replicas']:
            storage_logger.debug(
                f"Broker {broker_id} does not host {self.name}/{partition_id}. "
                f"Replicas for this partition: {metadata['replicas']}"
            )
            return None

        # Determine if this broker is the leader
        is_leader = (broker_id == metadata['leader'])

        partition = Partition(
            topic=self.name,
            partition_id=partition_id,
            data_dir=data_dir,
            is_leader=is_leader,
            leader_broker=metadata['leader'],
            replicas=metadata['replicas']
        )

        self.partitions[partition_id] = partition
        storage_logger.info(
            f"Created partition {self.name}/{partition_id} on broker {broker_id} "
            f"(leader: {is_leader})"
        )
        return partition

    def get_partition(self, partition_id: Optional[int] = None) -> Optional[Partition]:
        """Get a partition, optionally by ID.

        Args:
            partition_id: Specific partition ID, or None for random

        Returns:
            Partition object or None
        """
        if partition_id is not None:
            return self.partitions.get(partition_id)

        # Return random partition if none specified
        if self.partitions:
            return random.choice(list(self.partitions.values()))
        return None

    def get_leader_partition(self, partition_id: Optional[int] = None) -> Optional[Partition]:
        """Get a leader partition.

        Args:
            partition_id: Specific partition ID, or None for any leader

        Returns:
            Leader partition or None
        """
        if partition_id is not None:
            partition = self.partitions.get(partition_id)
            if partition and partition.is_leader:
                return partition
        else:
            # Return any leader partition
            for partition in self.partitions.values():
                if partition.is_leader:
                    return partition
        return None

    def get_all_partitions(self) -> List[Partition]:
        """Get all partitions hosted on this broker."""
        return list(self.partitions.values())

    def get_metadata(self) -> Dict:
        """Get topic metadata."""
        return {
            'name': self.name,
            'num_partitions': self.num_partitions,
            'replication_factor': self.replication_factor,
            'partitions': {
                pid: {
                    **self.partition_metadata.get(pid, {}),
                    'hosted': pid in self.partitions
                }
                for pid in range(self.num_partitions)
            }
        }

class TopicManager:
    """Manages all topics on a broker."""

    def __init__(self, broker_id: int, data_dir: str):
        """Initialize topic manager.

        Args:
            broker_id: This broker's ID
            data_dir: Data directory for this broker
        """
        self.broker_id = broker_id
        self.data_dir = data_dir
        self.topics: Dict[str, Topic] = {}

    def create_topic(self, name: str, num_partitions: int = 1,
                    replication_factor: int = 3,
                    broker_ids: List[int] = None) -> Topic:
        """Create a new topic.

        Args:
            name: Topic name
            num_partitions: Number of partitions
            replication_factor: Replication factor
            broker_ids: List of broker IDs in the cluster

        Returns:
            Topic object
        """
        if name in self.topics:
            return self.topics[name]

        topic = Topic(name, num_partitions, replication_factor)

        # Assign partitions to brokers
        if broker_ids:
            topic.assign_partitions(broker_ids)

            # Create partitions that this broker hosts
            for partition_id in range(num_partitions):
                partition = topic.create_partition(
                    partition_id, self.data_dir, self.broker_id
                )

        self.topics[name] = topic
        storage_logger.info(f"Created topic {name} on broker {self.broker_id}")
        return topic

    def create_topic_with_assignments(self, name: str, num_partitions: int,
                                     replication_factor: int,
                                     partition_assignments: Dict[int, Dict],
                                     broker_ids: List[int]) -> Topic:
        """Create a topic with pre-determined partition assignments.

        Args:
            name: Topic name
            num_partitions: Number of partitions
            replication_factor: Replication factor
            partition_assignments: Pre-determined partition assignments
            broker_ids: List of broker IDs in the cluster

        Returns:
            Topic object
        """
        if name in self.topics:
            return self.topics[name]

        topic = Topic(name, num_partitions, replication_factor)

        # Convert string keys to integers (JSON serialization converts int keys to strings)
        topic.partition_metadata = {
            int(k) if isinstance(k, str) else k: v
            for k, v in partition_assignments.items()
        }

        # Create partitions that this broker hosts
        for partition_id in range(num_partitions):
            partition = topic.create_partition(
                partition_id, self.data_dir, self.broker_id
            )
            if partition:
                storage_logger.info(
                    f"Created partition {name}/{partition_id} on broker {self.broker_id} "
                    f"(leader: {partition.is_leader})"
                )

        self.topics[name] = topic
        storage_logger.info(f"Created topic {name} with assignments on broker {self.broker_id}")
        return topic

    def get_topic(self, name: str) -> Optional[Topic]:
        """Get a topic by name."""
        return self.topics.get(name)

    def delete_topic(self, name: str):
        """Delete a topic."""
        if name in self.topics:
            topic = self.topics[name]
            for partition in topic.get_all_partitions():
                partition.close()
            del self.topics[name]
            storage_logger.info(f"Deleted topic {name}")

    def list_topics(self) -> List[str]:
        """List all topic names."""
        return list(self.topics.keys())

    def get_all_topics_metadata(self) -> Dict[str, Dict]:
        """Get metadata for all topics."""
        return {
            name: topic.get_metadata()
            for name, topic in self.topics.items()
        }