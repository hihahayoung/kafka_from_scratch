"""Topic management."""

import os
import json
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
        partitions_info = {}
        for pid in range(self.num_partitions):
            partition_data = {
                **self.partition_metadata.get(pid, {}),
                'hosted': pid in self.partitions
            }
            # Include HW and LEO from actual partition if hosted
            if pid in self.partitions:
                partition = self.partitions[pid]
                partition_data['high_watermark'] = partition.high_watermark
                partition_data['leo'] = partition.leo
            else:
                partition_data['high_watermark'] = 0
                partition_data['leo'] = 0

            partitions_info[pid] = partition_data

        return {
            'name': self.name,
            'num_partitions': self.num_partitions,
            'replication_factor': self.replication_factor,
            'partitions': partitions_info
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

        # Load existing topics from disk on startup
        self._load_existing_topics()

    def _load_existing_topics(self):
        """Load existing topics from disk on broker startup."""
        topics_dir = os.path.join(self.data_dir, 'topics')
        if not os.path.exists(topics_dir):
            return

        for topic_name in os.listdir(topics_dir):
            topic_path = os.path.join(topics_dir, topic_name)
            if not os.path.isdir(topic_path):
                continue

            # Find all partition directories
            partition_dirs = []
            for item in os.listdir(topic_path):
                if item.startswith('partition_') and os.path.isdir(os.path.join(topic_path, item)):
                    try:
                        partition_id = int(item.split('_')[1])
                        partition_dirs.append(partition_id)
                    except (ValueError, IndexError):
                        continue

            if not partition_dirs:
                continue

            # Load metadata from first partition to get topic info
            first_partition_id = min(partition_dirs)
            metadata_path = os.path.join(
                topic_path, f'partition_{first_partition_id}', 'metadata.json'
            )

            if not os.path.exists(metadata_path):
                continue

            try:
                with open(metadata_path, 'r') as f:
                    metadata = json.load(f)
            except (json.JSONDecodeError, IOError) as e:
                storage_logger.warning(f"Could not load metadata for {topic_name}: {e}")
                continue

            # Create Topic object
            replicas = metadata.get('replicas', [])
            replication_factor = len(replicas) if replicas else 1
            num_partitions = max(partition_dirs) + 1  # Assume contiguous partitions

            topic = Topic(topic_name, num_partitions, replication_factor)

            # Load metadata for each partition and reconstruct partition_metadata
            for partition_id in partition_dirs:
                partition_metadata_path = os.path.join(
                    topic_path, f'partition_{partition_id}', 'metadata.json'
                )
                if os.path.exists(partition_metadata_path):
                    try:
                        with open(partition_metadata_path, 'r') as f:
                            p_metadata = json.load(f)
                        topic.partition_metadata[partition_id] = {
                            'leader': p_metadata.get('leader_broker'),
                            'replicas': p_metadata.get('replicas', []),
                            'isr': p_metadata.get('isr', [])
                        }
                    except (json.JSONDecodeError, IOError):
                        continue

            # Create Partition objects for partitions this broker hosts
            for partition_id in partition_dirs:
                if partition_id in topic.partition_metadata:
                    p_meta = topic.partition_metadata[partition_id]
                    if self.broker_id in p_meta.get('replicas', []):
                        is_leader = (self.broker_id == p_meta.get('leader'))
                        partition = Partition(
                            topic=topic_name,
                            partition_id=partition_id,
                            data_dir=self.data_dir,
                            is_leader=is_leader,
                            leader_broker=p_meta.get('leader'),
                            replicas=p_meta.get('replicas', [])
                        )
                        topic.partitions[partition_id] = partition

            self.topics[topic_name] = topic
            storage_logger.info(
                f"Loaded existing topic {topic_name} with {len(topic.partitions)} partitions "
                f"on broker {self.broker_id}"
            )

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