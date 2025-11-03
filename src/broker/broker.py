"""Main broker implementation."""

import os
from typing import Dict, List, Optional, Any
from src.core.topic import TopicManager
from src.core.message import Message
from src.replication.replicator import ReplicationManager
from src.utils.logger import broker_logger
from src.utils.exceptions import TopicNotFoundException, PartitionNotFoundException
from config.broker_config import BrokerConfig
from config.cluster_config import CLUSTER_CONFIG

class Broker:
    """Kafka broker implementation."""

    def __init__(self, config: BrokerConfig):
        """Initialize broker.

        Args:
            config: Broker configuration
        """
        self.config = config
        self.broker_id = config.broker_id
        self.data_dir = config.data_dir

        # Ensure data directory exists
        config.ensure_data_dir()

        # Initialize components
        self.topic_manager = TopicManager(self.broker_id, self.data_dir)
        self.replication_manager = ReplicationManager(
            self.broker_id,
            CLUSTER_CONFIG.get_broker_urls()
        )

        broker_logger.info(f"Initialized broker {self.broker_id} on port {config.port}")

    def create_topic(self, name: str, num_partitions: int = 1,
                    replication_factor: int = 3) -> Dict[str, Any]:
        """Create a new topic.

        Args:
            name: Topic name
            num_partitions: Number of partitions
            replication_factor: Replication factor

        Returns:
            Topic metadata
        """
        # Create topic locally first
        topic = self.topic_manager.create_topic(
            name, num_partitions, replication_factor,
            CLUSTER_CONFIG.brokers
        )

        # Get partition assignments
        partition_assignments = topic.partition_metadata

        # Propagate topic creation to other brokers
        import requests
        for other_broker_id in CLUSTER_CONFIG.brokers:
            if other_broker_id != self.broker_id:
                broker_url = f"http://localhost:{5001 + other_broker_id}"
                try:
                    response = requests.post(
                        f"{broker_url}/internal/create-topic",
                        json={
                            'name': name,
                            'num_partitions': num_partitions,
                            'replication_factor': replication_factor,
                            'partition_assignments': partition_assignments
                        }
                    )
                    if response.status_code == 200:
                        broker_logger.info(
                            f"Successfully propagated topic {name} to broker {other_broker_id}"
                        )
                    else:
                        broker_logger.error(
                            f"Failed to propagate topic {name} to broker {other_broker_id}: "
                            f"{response.status_code}"
                        )
                except Exception as e:
                    broker_logger.error(
                        f"Failed to connect to broker {other_broker_id} for topic propagation: {e}"
                    )

        # Start replication for each partition this broker hosts
        for partition in topic.get_all_partitions():
            self.replication_manager.start_replication(
                name, partition.partition_id, partition, partition.is_leader
            )

        broker_logger.info(f"Created topic {name} on broker {self.broker_id}")
        return topic.get_metadata()

    def create_topic_replicas(self, name: str, num_partitions: int,
                             replication_factor: int,
                             partition_assignments: Dict[int, Dict]) -> Dict[str, Any]:
        """Create topic replicas on this broker (called by other brokers).

        Args:
            name: Topic name
            num_partitions: Number of partitions
            replication_factor: Replication factor
            partition_assignments: Pre-determined partition assignments

        Returns:
            Topic metadata
        """
        broker_logger.info(
            f"Broker {self.broker_id} received create_topic_replicas for {name}. "
            f"Assignments: {partition_assignments}"
        )

        # Check if topic already exists
        existing_topic = self.topic_manager.get_topic(name)
        if existing_topic:
            broker_logger.info(f"Topic {name} already exists on broker {self.broker_id}")
            return existing_topic.get_metadata()

        # Create topic with given assignments
        topic = self.topic_manager.create_topic_with_assignments(
            name, num_partitions, replication_factor,
            partition_assignments, CLUSTER_CONFIG.brokers
        )

        # Start replication for each partition this broker hosts
        for partition in topic.get_all_partitions():
            self.replication_manager.start_replication(
                name, partition.partition_id, partition, partition.is_leader
            )

        broker_logger.info(f"Created topic replicas for {name} on broker {self.broker_id}")
        return topic.get_metadata()

    def produce_message(self, topic_name: str, value: str,
                       key: Optional[str] = None,
                       partition_id: Optional[int] = None,
                       headers: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """Produce a message to a topic.

        Args:
            topic_name: Topic name
            value: Message value
            key: Optional message key
            partition_id: Optional target partition
            headers: Optional message headers

        Returns:
            Dictionary with offset and partition info
        """
        from src.utils.exceptions import NotLeaderException

        topic = self.topic_manager.get_topic(topic_name)
        if not topic:
            raise TopicNotFoundException(f"Topic {topic_name} not found")

        # Get leader partition
        partition = topic.get_leader_partition(partition_id)
        if not partition:
            # This broker doesn't have a leader partition
            # Return error indicating client should try another broker
            if partition_id is not None:
                # Specific partition requested
                part_metadata = topic.partition_metadata.get(partition_id)
                if part_metadata:
                    leader = part_metadata.get('leader')
                    raise NotLeaderException(
                        f"Broker {self.broker_id} is not the leader for partition {partition_id}. "
                        f"Leader is broker {leader}. Please produce to broker {leader} on port {5001 + leader}"
                    )
            raise NotLeaderException(
                f"Broker {self.broker_id} has no leader partitions for topic {topic_name}. "
                f"Try another broker."
            )

        # Verify this partition is really a leader (double check)
        if not partition.is_leader:
            raise NotLeaderException(
                f"Broker {self.broker_id} is not the leader for partition {partition.partition_id}"
            )

        # Create message
        message = Message(
            key=key,
            value=value,
            headers=headers or {},
            partition=partition.partition_id
        )

        # Append to partition
        offset = partition.append(message)

        broker_logger.info(
            f"Produced message to {topic_name}/{partition.partition_id} at offset {offset}"
        )

        return {
            'topic': topic_name,
            'partition': partition.partition_id,
            'offset': offset,
            'timestamp': message.timestamp
        }

    def consume_messages(self, topic_name: str,
                        partition_id: Optional[int] = None,
                        offset: int = 0,
                        max_messages: int = 10) -> Dict[str, Any]:
        """Consume messages from a topic.

        Args:
            topic_name: Topic name
            partition_id: Optional specific partition
            offset: Starting offset
            max_messages: Maximum messages to fetch

        Returns:
            Dictionary with messages and metadata
        """
        topic = self.topic_manager.get_topic(topic_name)
        if not topic:
            raise TopicNotFoundException(f"Topic {topic_name} not found")

        # Get leader partition
        partition = topic.get_leader_partition(partition_id)
        if not partition:
            raise PartitionNotFoundException(
                f"No leader partition found for topic {topic_name}"
            )

        # Read messages
        messages = partition.read(offset, max_messages)

        # Convert to consumer format
        consumer_messages = []
        for msg in messages:
            consumer_messages.append({
                'topic': topic_name,
                'partition': partition.partition_id,
                'offset': msg.offset,
                'timestamp': msg.timestamp,
                'key': msg.key,
                'value': msg.value,
                'headers': msg.headers
            })

        broker_logger.debug(
            f"Consumed {len(consumer_messages)} messages from {topic_name}/{partition.partition_id}"
        )

        return {
            'messages': consumer_messages,
            'partition': partition.partition_id,
            'high_watermark': partition.high_watermark
        }

    def handle_replica_fetch(self, topic_name: str, partition_id: int,
                            from_offset: int) -> Dict[str, Any]:
        """Handle replica fetch request from follower.

        Args:
            topic_name: Topic name
            partition_id: Partition ID
            from_offset: Starting offset

        Returns:
            Replication data
        """
        topic = self.topic_manager.get_topic(topic_name)
        if not topic:
            raise TopicNotFoundException(f"Topic {topic_name} not found")

        partition = topic.get_partition(partition_id)
        if not partition:
            raise PartitionNotFoundException(f"Partition {partition_id} not found")

        return self.replication_manager.handle_replica_fetch(
            topic_name, partition_id, partition, from_offset
        )

    def update_isr(self, topic_name: str, partition_id: int,
                  broker_id: int, replicated_offset: int):
        """Update ISR for a partition.

        Args:
            topic_name: Topic name
            partition_id: Partition ID
            broker_id: Follower broker ID
            replicated_offset: Latest replicated offset
        """
        topic = self.topic_manager.get_topic(topic_name)
        if not topic:
            return

        partition = topic.get_partition(partition_id)
        if not partition:
            return

        self.replication_manager.update_isr(
            topic_name, partition_id, partition, broker_id, replicated_offset
        )

    def get_broker_info(self) -> Dict[str, Any]:
        """Get broker information."""
        return {
            'broker_id': self.broker_id,
            'host': self.config.host,
            'port': self.config.port,
            'topics': self.topic_manager.list_topics(),
            'status': 'running'
        }

    def get_topics(self) -> List[Dict[str, Any]]:
        """Get all topics metadata."""
        topics = []
        for topic_name in self.topic_manager.list_topics():
            topic = self.topic_manager.get_topic(topic_name)
            topics.append(topic.get_metadata())
        return topics

    def get_topic_metadata(self, topic_name: str) -> Dict[str, Any]:
        """Get metadata for a specific topic."""
        topic = self.topic_manager.get_topic(topic_name)
        if not topic:
            raise TopicNotFoundException(f"Topic {topic_name} not found")
        return topic.get_metadata()

    def delete_topic(self, topic_name: str):
        """Delete a topic."""
        self.topic_manager.delete_topic(topic_name)
        broker_logger.info(f"Deleted topic {topic_name}")

    def handle_leader_election(self, topic_name: str, partition_id: int, new_leader: int):
        """Handle leader election for a partition.

        Args:
            topic_name: Topic name
            partition_id: Partition ID
            new_leader: New leader broker ID
        """
        topic = self.topic_manager.get_topic(topic_name)
        if not topic:
            raise TopicNotFoundException(f"Topic {topic_name} not found")

        partition = topic.get_partition(partition_id)
        if not partition:
            raise PartitionNotFoundException(f"Partition {partition_id} not found")

        # Update partition metadata
        if partition_id in topic.partition_metadata:
            old_leader = topic.partition_metadata[partition_id]['leader']
            topic.partition_metadata[partition_id]['leader'] = new_leader

            # If this broker is the new leader, update the partition
            if new_leader == self.broker_id:
                partition.is_leader = True
                partition.leader_broker = new_leader
                broker_logger.info(
                    f"Broker {self.broker_id} is now the leader for {topic_name}/{partition_id}"
                )
            else:
                partition.is_leader = False
                partition.leader_broker = new_leader
                broker_logger.info(
                    f"Broker {self.broker_id} acknowledges new leader {new_leader} "
                    f"for {topic_name}/{partition_id}"
                )

            # Update replication manager
            self.replication_manager.handle_leader_change(
                topic_name, partition_id, new_leader, partition.is_leader
            )

    def check_and_elect_leaders(self):
        """Check broker health and elect new leaders if needed."""
        import requests

        for topic_name in self.topic_manager.list_topics():
            topic = self.topic_manager.get_topic(topic_name)

            for partition_id, metadata in topic.partition_metadata.items():
                current_leader = metadata['leader']

                # Check if current leader is alive
                leader_alive = False
                if current_leader == self.broker_id:
                    leader_alive = True  # We are the leader and we're alive
                else:
                    # Check if the leader broker is responding
                    try:
                        broker_url = f"http://localhost:{5001 + current_leader}"
                        response = requests.get(f"{broker_url}/internal/check-health", timeout=1)
                        if response.status_code == 200:
                            leader_alive = True
                    except:
                        leader_alive = False

                # If leader is dead and we're in the ISR, try to become leader
                if not leader_alive:
                    isr = metadata.get('isr', [])

                    # Remove the dead leader from ISR
                    if current_leader in isr:
                        isr.remove(current_leader)
                        metadata['isr'] = isr
                        broker_logger.info(
                            f"Removed dead leader {current_leader} from ISR for {topic_name}/{partition_id}. "
                            f"Remaining ISR: {isr}"
                        )

                    # Find first alive broker in ISR
                    for candidate in isr:
                        if candidate == current_leader:
                            continue  # Skip the dead leader (shouldn't happen after removal)

                        # Check if candidate is alive
                        if candidate == self.broker_id:
                            # We are a candidate and we're alive, become leader
                            broker_logger.info(
                                f"Broker {self.broker_id} detecting leader failure for "
                                f"{topic_name}/{partition_id}. Electing self as new leader."
                            )

                            # Update local state
                            self.handle_leader_election(topic_name, partition_id, self.broker_id)

                            # Notify other brokers
                            for other_broker_id in CLUSTER_CONFIG.brokers:
                                if other_broker_id != self.broker_id:
                                    try:
                                        broker_url = f"http://localhost:{5001 + other_broker_id}"
                                        requests.post(
                                            f"{broker_url}/internal/elect-leader",
                                            json={
                                                'topic': topic_name,
                                                'partition': partition_id,
                                                'new_leader': self.broker_id
                                            },
                                            timeout=1
                                        )
                                    except:
                                        pass  # Broker might be down
                            break
                        else:
                            # Check if another candidate is alive
                            try:
                                broker_url = f"http://localhost:{5001 + candidate}"
                                response = requests.get(f"{broker_url}/internal/check-health", timeout=1)
                                if response.status_code == 200:
                                    # Let this candidate become leader
                                    break
                            except:
                                continue

    def shutdown(self):
        """Shutdown the broker."""
        self.replication_manager.stop()
        broker_logger.info(f"Broker {self.broker_id} shutting down")