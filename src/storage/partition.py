import os
import json
import threading
from typing import List, Optional, Dict, Any
from src.storage.log_segment import LogSegment
from src.core.message import Message
from src.utils.logger import storage_logger
from src.utils.exceptions import NotLeaderException, OffsetOutOfRangeException

class Partition:
    """Partition with replication support."""

    def __init__(self, topic: str, partition_id: int, data_dir: str,
                 is_leader: bool = False, leader_broker: Optional[int] = None,
                 replicas: List[int] = None):
        """Initialize a partition.

        Args:
            topic: Topic name
            partition_id: Partition ID
            data_dir: Base data directory for this broker
            is_leader: Whether this broker is the leader for this partition
            leader_broker: ID of the leader broker
            replicas: List of broker IDs that have replicas
        """
        self.topic = topic
        self.partition_id = partition_id
        self.data_dir = os.path.join(data_dir, 'topics', topic, f'partition_{partition_id}')
        self.is_leader = is_leader
        self.leader_broker = leader_broker
        self.replicas = replicas or []
        self.lock = threading.RLock()

        # Log segment (used by both leader and followers)
        self.log_segment = None

        # Metadata
        self.metadata_path = os.path.join(self.data_dir, 'metadata.json')
        self.high_watermark = 0
        self.leo = 0  # Log End Offset
        self.isr = self.replicas.copy() if self.replicas else []  # Initially all replicas are in sync

        self._ensure_directory()
        self._load_metadata()

        # Initialize log segment for both leader and followers
        # Both maintain their own log files
        log_path = os.path.join(self.data_dir, '00000000000000000000.log')
        self.log_segment = LogSegment(0, log_path)
        self._update_leo()

    def _ensure_directory(self):
        """Ensure partition directory exists."""
        os.makedirs(self.data_dir, exist_ok=True)

    def _load_metadata(self):
        """Load partition metadata."""
        if os.path.exists(self.metadata_path):
            try:
                with open(self.metadata_path, 'r') as f:
                    metadata = json.load(f)
                    self.high_watermark = metadata.get('high_watermark', 0)
                    self.leo = metadata.get('leo', 0)
                    self.isr = metadata.get('isr', [])
            except (json.JSONDecodeError, KeyError) as e:
                storage_logger.warning(f"Could not load metadata: {e}")

    def _save_metadata(self):
        """Save partition metadata."""
        metadata = {
            'topic': self.topic,
            'partition_id': self.partition_id,
            'is_leader': self.is_leader,
            'leader_broker': self.leader_broker,
            'replicas': self.replicas,
            'high_watermark': self.high_watermark,
            'leo': self.leo,
            'isr': self.isr
        }
        with open(self.metadata_path, 'w') as f:
            json.dump(metadata, f, indent=2)

    def _update_leo(self):
        """Update Log End Offset."""
        if self.log_segment:
            last_offset = self.log_segment.get_last_offset()
            if last_offset is not None:
                self.leo = last_offset + 1
            else:
                self.leo = 0

    def append(self, message: Message) -> int:
        """Append a message to the partition (leader only).

        Args:
            message: Message to append

        Returns:
            The offset of the appended message

        Raises:
            NotLeaderException: If this broker is not the leader
        """
        if not self.is_leader:
            raise NotLeaderException(
                f"Cannot append to partition {self.partition_id}. "
                f"This broker is not the leader. Leader is broker {self.leader_broker}"
            )

        with self.lock:
            offset = self.log_segment.append(message)
            self.leo = offset + 1

            # Update high watermark (for now, immediately commit)
            # In a real system, this would wait for ISR confirmation
            self.high_watermark = self.leo

            self._save_metadata()
            storage_logger.info(
                f"Appended message to {self.topic}/{self.partition_id} at offset {offset}. "
                f"LEO: {self.leo}, HW: {self.high_watermark}"
            )
            return offset

    def read(self, start_offset: int, max_messages: int = 100,
             consumer_can_read_uncommitted: bool = False) -> List[Message]:
        """Read messages from the partition.

        Args:
            start_offset: Starting offset
            max_messages: Maximum number of messages to read
            consumer_can_read_uncommitted: Whether to allow reading beyond HW

        Returns:
            List of messages

        Note:
            Consumer reads should go to leader, but this allows internal reads
            from followers for debugging/monitoring purposes.
        """
        if not self.is_leader:
            # For consumer reads, we should redirect to leader
            # But allow reading from follower's log for internal purposes
            storage_logger.debug(
                f"Reading from follower partition {self.partition_id}. "
                f"Note: Consumer reads should go to leader {self.leader_broker}"
            )

        with self.lock:
            if start_offset < 0:
                raise OffsetOutOfRangeException(f"Offset {start_offset} is negative")

            # Check high watermark unless reading uncommitted
            if not consumer_can_read_uncommitted and start_offset >= self.high_watermark:
                return []

            messages = self.log_segment.read(start_offset, max_messages)

            # Filter messages beyond high watermark for consumers
            if not consumer_can_read_uncommitted:
                messages = [m for m in messages if m.offset < self.high_watermark]

            return messages

    def get_latest_offset(self) -> int:
        """Get the latest committed offset (high watermark)."""
        return self.high_watermark

    def get_leo(self) -> int:
        """Get the Log End Offset."""
        return self.leo

    def update_isr(self, broker_id: int, replicated_offset: int):
        """Update ISR based on follower's replicated offset.

        Args:
            broker_id: Broker ID of the follower
            replicated_offset: Latest offset replicated by the follower
        """
        if not self.is_leader:
            return

        with self.lock:
            # Add to ISR if caught up (within acceptable lag)
            lag = self.leo - replicated_offset
            if lag <= 5:  # Acceptable lag of 5 messages
                if broker_id not in self.isr:
                    self.isr.append(broker_id)
                    storage_logger.info(f"Added broker {broker_id} to ISR for {self.topic}/{self.partition_id}")
            else:
                # Remove from ISR if lagging
                if broker_id in self.isr:
                    self.isr.remove(broker_id)
                    storage_logger.warning(
                        f"Removed broker {broker_id} from ISR for {self.topic}/{self.partition_id}. "
                        f"Lag: {lag}"
                    )

            self._update_high_watermark()
            self._save_metadata()

    def _update_high_watermark(self):
        """Update high watermark based on ISR."""
        if not self.isr:
            # If no followers in ISR, HW = LEO (leader only)
            self.high_watermark = self.leo
        else:
            # In a real system, we'd track each ISR member's offset
            # For simplicity, we'll advance HW when ISR is healthy
            self.high_watermark = self.leo

    def get_replication_data(self, from_offset: int) -> List[Dict[str, Any]]:
        """Get data for replication starting from given offset.

        Args:
            from_offset: Starting offset for replication

        Returns:
            List of message dictionaries
        """
        if not self.is_leader:
            raise NotLeaderException("Only leader can provide replication data")

        with self.lock:
            messages = self.log_segment.read(from_offset, max_messages=100)
            return [m.model_dump() for m in messages]

    def apply_replicated_data(self, messages: List[Dict[str, Any]]) -> int:
        """Apply replicated data from leader (follower only).

        Args:
            messages: List of message dictionaries from leader

        Returns:
            Last replicated offset
        """
        if self.is_leader:
            raise Exception("Leader cannot apply replicated data")

        with self.lock:
            # Followers maintain their own copy of the log
            if messages:
                last_offset = -1
                for msg_dict in messages:
                    # Convert dictionary back to Message object
                    message = Message(**msg_dict)

                    # Check if we already have this message (avoid duplicates)
                    if message.offset is not None and message.offset >= self.leo:
                        # Append to follower's log
                        self.log_segment.append(message)
                        last_offset = message.offset
                        storage_logger.debug(
                            f"Follower replicated message at offset {message.offset} "
                            f"for {self.topic}/{self.partition_id}"
                        )

                if last_offset >= 0:
                    self.leo = last_offset + 1
                    self._save_metadata()
                    storage_logger.info(
                        f"Follower updated LEO to {self.leo} for {self.topic}/{self.partition_id}"
                    )
                    return last_offset

            return self.leo - 1 if self.leo > 0 else -1

    def get_metadata(self) -> Dict[str, Any]:
        """Get partition metadata."""
        return {
            'topic': self.topic,
            'partition': self.partition_id,
            'leader': self.leader_broker,
            'replicas': self.replicas,
            'isr': self.isr,
            'high_watermark': self.high_watermark,
            'leo': self.leo,
            'is_leader': self.is_leader
        }

    def close(self):
        """Close the partition and save metadata."""
        with self.lock:
            self._save_metadata()
            if self.log_segment:
                self.log_segment.close()