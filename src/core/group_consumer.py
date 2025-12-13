"""Consumer client with consumer group support."""

import requests
import threading
import time
from typing import List, Dict, Optional, Any, Callable
from src.core.message import ConsumerRecord
from src.utils.logger import api_logger


class GroupConsumer:
    """Kafka consumer with consumer group support."""

    def __init__(self, group_id: str, consumer_id: str,
                 coordinator_url: str = "http://localhost:6001",
                 broker_urls: List[str] = None,
                 auto_commit: bool = True,
                 auto_commit_interval_ms: int = 5000):
        """Initialize group consumer.

        Args:
            group_id: Consumer group ID
            consumer_id: Client-provided consumer ID
            coordinator_url: URL of the consumer group coordinator
            broker_urls: List of broker URLs
            auto_commit: Whether to auto-commit offsets
            auto_commit_interval_ms: Auto-commit interval in milliseconds
        """
        self.group_id = group_id
        self.consumer_id = consumer_id
        self.coordinator_url = coordinator_url
        self.broker_urls = broker_urls or [
            "http://localhost:5001",
            "http://localhost:5002",
            "http://localhost:5003"
        ]

        # Group membership
        self.member_id: Optional[str] = None
        self.generation_id: Optional[int] = None
        self.leader_id: Optional[str] = None
        self.assignment: Dict[str, List[int]] = {}  # topic -> partitions

        # Offset tracking: topic -> partition -> offset
        self.offsets: Dict[str, Dict[int, int]] = {}

        # Auto-commit settings
        self.auto_commit = auto_commit
        self.auto_commit_interval_ms = auto_commit_interval_ms

        # Threads
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._auto_commit_thread: Optional[threading.Thread] = None
        self._running = False
        self._needs_rejoin = False

        # Callbacks
        self._on_partitions_assigned: Optional[Callable[[Dict[str, List[int]]], None]] = None
        self._on_partitions_revoked: Optional[Callable[[Dict[str, List[int]]], None]] = None

    def set_partition_callbacks(self,
                               on_assigned: Callable[[Dict[str, List[int]]], None] = None,
                               on_revoked: Callable[[Dict[str, List[int]]], None] = None):
        """Set callbacks for partition assignment changes.

        Args:
            on_assigned: Called when partitions are assigned
            on_revoked: Called when partitions are revoked
        """
        self._on_partitions_assigned = on_assigned
        self._on_partitions_revoked = on_revoked

    def subscribe(self, topics: List[str]):
        """Subscribe to topics and join consumer group.

        Args:
            topics: List of topics to subscribe to
        """
        self._join_group(topics)
        self._sync_group()
        self._fetch_committed_offsets()
        self._running = True
        self._start_heartbeat()

        if self.auto_commit:
            self._start_auto_commit()

        api_logger.info(
            f"Consumer {self.consumer_id} subscribed to {topics} in group {self.group_id}. "
            f"Assignment: {self.assignment}"
        )

    def poll(self, timeout_ms: int = 1000, max_messages: int = 100) -> List[ConsumerRecord]:
        """Poll for new messages from assigned partitions.

        Args:
            timeout_ms: Polling timeout in milliseconds
            max_messages: Maximum messages per partition

        Returns:
            List of ConsumerRecord objects
        """
        if self._needs_rejoin:
            self._rejoin()

        records = []
        for topic, partitions in self.assignment.items():
            for partition in partitions:
                offset = self.offsets.get(topic, {}).get(partition, 0)
                messages = self._fetch_messages(topic, partition, offset, max_messages)
                records.extend(messages)

                # Update local offset
                if messages:
                    last_offset = messages[-1].offset
                    if topic not in self.offsets:
                        self.offsets[topic] = {}
                    self.offsets[topic][partition] = last_offset + 1

        return records

    def commit(self, offsets: Dict[str, Dict[int, int]] = None):
        """Commit offsets.

        Args:
            offsets: Offsets to commit (current position if not specified)
        """
        to_commit = offsets or self.offsets
        if not to_commit:
            return

        # Find a broker to commit to
        for broker_url in self.broker_urls:
            try:
                response = requests.post(
                    f"{broker_url}/api/v1/consumer-groups/{self.group_id}/offsets",
                    json={'offsets': to_commit},
                    timeout=5
                )
                if response.status_code == 200:
                    api_logger.debug(f"Committed offsets for group {self.group_id}")
                    return
            except Exception as e:
                api_logger.warning(f"Failed to commit to {broker_url}: {e}")
                continue

        api_logger.error(f"Failed to commit offsets to any broker")

    def close(self):
        """Leave group and cleanup."""
        self._running = False

        # Stop threads
        if self._heartbeat_thread:
            self._heartbeat_thread.join(timeout=5)
        if self._auto_commit_thread:
            self._auto_commit_thread.join(timeout=5)

        # Commit final offsets
        if self.auto_commit:
            self.commit()

        # Leave group
        self._leave_group()

        api_logger.info(f"Consumer {self.consumer_id} closed")

    def _join_group(self, topics: List[str]):
        """Join the consumer group.

        Args:
            topics: Topics to subscribe to
        """
        try:
            response = requests.post(
                f"{self.coordinator_url}/api/v1/groups/{self.group_id}/join",
                json={
                    'consumer_id': self.consumer_id,
                    'topics': topics
                },
                timeout=30
            )

            if response.status_code == 200:
                data = response.json()
                self.member_id = data.get('member_id')
                self.generation_id = data.get('generation_id')
                self.leader_id = data.get('leader_id')
                api_logger.info(
                    f"Joined group {self.group_id} as {self.member_id}, "
                    f"generation {self.generation_id}"
                )
            else:
                raise Exception(f"Failed to join group: {response.text}")
        except Exception as e:
            api_logger.error(f"Error joining group: {e}")
            raise

    def _sync_group(self):
        """Sync with group to get partition assignment."""
        try:
            response = requests.post(
                f"{self.coordinator_url}/api/v1/groups/{self.group_id}/sync",
                json={
                    'member_id': self.member_id,
                    'generation_id': self.generation_id
                },
                timeout=30
            )

            if response.status_code == 200:
                data = response.json()
                old_assignment = self.assignment.copy()
                self.assignment = data.get('assignment', {})

                # Call callbacks
                if self._on_partitions_revoked and old_assignment:
                    self._on_partitions_revoked(old_assignment)
                if self._on_partitions_assigned and self.assignment:
                    self._on_partitions_assigned(self.assignment)

                api_logger.info(f"Synced with group, assignment: {self.assignment}")
            else:
                raise Exception(f"Failed to sync: {response.text}")
        except Exception as e:
            api_logger.error(f"Error syncing: {e}")
            raise

    def _fetch_committed_offsets(self):
        """Fetch committed offsets from broker."""
        topics = list(self.assignment.keys())
        if not topics:
            return

        for broker_url in self.broker_urls:
            try:
                response = requests.get(
                    f"{broker_url}/api/v1/consumer-groups/{self.group_id}/offsets",
                    params={'topics': ','.join(topics)},
                    timeout=5
                )

                if response.status_code == 200:
                    data = response.json()
                    fetched = data.get('offsets', {})

                    # Update local offsets with committed values
                    for topic, partitions in fetched.items():
                        if topic not in self.offsets:
                            self.offsets[topic] = {}
                        for partition, offset in partitions.items():
                            self.offsets[topic][int(partition)] = offset

                    api_logger.debug(f"Fetched committed offsets: {self.offsets}")
                    return
            except Exception as e:
                api_logger.warning(f"Failed to fetch offsets from {broker_url}: {e}")
                continue

    def _fetch_messages(self, topic: str, partition: int,
                       offset: int, max_messages: int) -> List[ConsumerRecord]:
        """Fetch messages from a partition.

        Args:
            topic: Topic name
            partition: Partition number
            offset: Starting offset
            max_messages: Maximum messages to fetch

        Returns:
            List of ConsumerRecord objects
        """
        for broker_url in self.broker_urls:
            try:
                url = f"{broker_url}/api/v1/topics/{topic}/partitions/{partition}/messages"
                response = requests.get(
                    url,
                    params={'offset': offset, 'limit': max_messages},
                    timeout=5
                )

                if response.status_code == 200:
                    data = response.json()
                    messages = data.get('messages', [])
                    return [ConsumerRecord(**msg) for msg in messages]
                elif response.status_code == 503:
                    # Not leader, try next broker
                    continue
            except Exception as e:
                api_logger.warning(f"Failed to fetch from {broker_url}: {e}")
                continue

        return []

    def _leave_group(self):
        """Leave the consumer group."""
        if not self.member_id:
            return

        try:
            requests.post(
                f"{self.coordinator_url}/api/v1/groups/{self.group_id}/leave",
                json={'member_id': self.member_id},
                timeout=5
            )
            api_logger.info(f"Left group {self.group_id}")
        except Exception as e:
            api_logger.warning(f"Error leaving group: {e}")

    def _start_heartbeat(self):
        """Start heartbeat thread."""
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            daemon=True
        )
        self._heartbeat_thread.start()

    def _heartbeat_loop(self):
        """Send periodic heartbeats."""
        while self._running:
            try:
                response = requests.post(
                    f"{self.coordinator_url}/api/v1/groups/{self.group_id}/heartbeat",
                    json={
                        'member_id': self.member_id,
                        'generation_id': self.generation_id
                    },
                    timeout=5
                )

                if response.status_code == 200:
                    data = response.json()
                    status = data.get('status')

                    if status == 'rebalance':
                        api_logger.info("Rebalance needed, will rejoin on next poll")
                        self._needs_rejoin = True
                    elif status in ('unknown_group', 'unknown_member'):
                        api_logger.warning(f"Heartbeat error: {status}, will rejoin")
                        self._needs_rejoin = True

            except Exception as e:
                api_logger.warning(f"Heartbeat error: {e}")

            time.sleep(3)  # 3 second heartbeat interval

    def _start_auto_commit(self):
        """Start auto-commit thread."""
        self._auto_commit_thread = threading.Thread(
            target=self._auto_commit_loop,
            daemon=True
        )
        self._auto_commit_thread.start()

    def _auto_commit_loop(self):
        """Periodically commit offsets."""
        interval_s = self.auto_commit_interval_ms / 1000
        while self._running:
            time.sleep(interval_s)
            if self._running and self.offsets:
                try:
                    self.commit()
                except Exception as e:
                    api_logger.warning(f"Auto-commit error: {e}")

    def _rejoin(self):
        """Rejoin the group after rebalance."""
        self._needs_rejoin = False
        topics = list(self.assignment.keys()) if self.assignment else []

        if topics:
            self._join_group(topics)
            self._sync_group()
            self._fetch_committed_offsets()

    def get_assignment(self) -> Dict[str, List[int]]:
        """Get current partition assignment.

        Returns:
            Dict of topic -> [partitions]
        """
        return self.assignment.copy()

    def get_position(self, topic: str, partition: int) -> int:
        """Get current position for a partition.

        Args:
            topic: Topic name
            partition: Partition number

        Returns:
            Current offset position
        """
        return self.offsets.get(topic, {}).get(partition, 0)
