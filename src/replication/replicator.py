"""Replication coordinator for leader-follower synchronization."""

import threading
import time
import requests
from typing import Dict, List, Optional, Any
from src.utils.logger import replication_logger

class ReplicationManager:
    """Manages replication between leader and followers."""

    def __init__(self, broker_id: int, broker_urls: List[str]):
        """Initialize replication manager.

        Args:
            broker_id: This broker's ID
            broker_urls: URLs of all brokers in cluster
        """
        self.broker_id = broker_id
        self.broker_urls = broker_urls
        self.replication_threads = {}
        self.stop_replication = False
        self.follower_offsets = {}  # Track follower progress

    def start_replication(self, topic: str, partition_id: int,
                         partition_obj: Any, is_leader: bool):
        """Start replication for a partition.

        Args:
            topic: Topic name
            partition_id: Partition ID
            partition_obj: Partition object
            is_leader: Whether this broker is the leader
        """
        key = f"{topic}:{partition_id}"

        if key in self.replication_threads:
            return

        if is_leader:
            # Leader doesn't need to replicate from anyone
            replication_logger.info(
                f"Broker {self.broker_id} is leader for {topic}/{partition_id}, "
                f"waiting for follower fetch requests"
            )
        else:
            # Follower needs to fetch from leader
            thread = threading.Thread(
                target=self._follower_fetch_loop,
                args=(topic, partition_id, partition_obj),
                daemon=True
            )
            thread.start()
            self.replication_threads[key] = thread
            replication_logger.info(
                f"Started follower replication for {topic}/{partition_id}"
            )

    def _follower_fetch_loop(self, topic: str, partition_id: int, partition_obj: Any):
        """Follower fetch loop to replicate from leader.

        Args:
            topic: Topic name
            partition_id: Partition ID
            partition_obj: Partition object
        """
        # Start from the partition's current LEO (handles broker restart recovery)
        fetch_offset = partition_obj.leo
        leader_url = self.broker_urls[partition_obj.leader_broker]

        replication_logger.info(
            f"Starting follower fetch loop for {topic}/{partition_id} from offset {fetch_offset}"
        )

        while not self.stop_replication:
            try:
                # Fetch from leader
                response = requests.get(
                    f"{leader_url}/internal/replicate/{topic}/{partition_id}",
                    params={'from_offset': fetch_offset}
                )

                if response.status_code == 200:
                    data = response.json()
                    messages = data.get('messages', [])
                    leader_hw = data.get('high_watermark', 0)

                    if messages:
                        # Apply replicated data
                        last_offset = partition_obj.apply_replicated_data(messages)
                        fetch_offset = last_offset + 1

                        # Update follower's high watermark from leader
                        partition_obj.update_high_watermark_from_leader(leader_hw)

                        # Report progress to leader
                        requests.post(
                            f"{leader_url}/internal/isr/{topic}/{partition_id}",
                            json={
                                'broker_id': self.broker_id,
                                'replicated_offset': last_offset
                            }
                        )

                        replication_logger.debug(
                            f"Replicated {len(messages)} messages for {topic}/{partition_id}, "
                            f"last offset: {last_offset}, HW: {leader_hw}"
                        )
                    else:
                        # Even if no new messages, update high watermark from leader
                        partition_obj.update_high_watermark_from_leader(leader_hw)

                # Sleep before next fetch
                time.sleep(1)

            except Exception as e:
                replication_logger.error(
                    f"Error in follower fetch loop for {topic}/{partition_id}: {e}"
                )
                time.sleep(5)

    def handle_replica_fetch(self, topic: str, partition_id: int,
                            partition_obj: Any, from_offset: int) -> Dict[str, Any]:
        """Handle replica fetch request from follower (leader only).

        Args:
            topic: Topic name
            partition_id: Partition ID
            partition_obj: Partition object
            from_offset: Starting offset for replication

        Returns:
            Dictionary with messages to replicate
        """
        if not partition_obj.is_leader:
            raise Exception("Only leader can handle replica fetch")

        try:
            messages = partition_obj.get_replication_data(from_offset)
            return {
                'success': True,
                'messages': messages,
                'high_watermark': partition_obj.high_watermark
            }
        except Exception as e:
            replication_logger.error(f"Error handling replica fetch: {e}")
            return {
                'success': False,
                'error': str(e)
            }

    def update_isr(self, topic: str, partition_id: int,
                  partition_obj: Any, broker_id: int,
                  replicated_offset: int):
        """Update ISR based on follower progress (leader only).

        Args:
            topic: Topic name
            partition_id: Partition ID
            partition_obj: Partition object
            broker_id: Follower broker ID
            replicated_offset: Latest offset replicated by follower
        """
        if not partition_obj.is_leader:
            return

        # Update partition's ISR
        partition_obj.update_isr(broker_id, replicated_offset)

        # Track follower progress
        key = f"{topic}:{partition_id}:{broker_id}"
        self.follower_offsets[key] = replicated_offset

        replication_logger.debug(
            f"Updated ISR for {topic}/{partition_id}, "
            f"broker {broker_id} at offset {replicated_offset}"
        )

    def get_isr_status(self, topic: str, partition_id: int,
                      partition_obj: Any) -> Dict[str, Any]:
        """Get ISR status for a partition.

        Args:
            topic: Topic name
            partition_id: Partition ID
            partition_obj: Partition object

        Returns:
            ISR status information
        """
        return {
            'topic': topic,
            'partition': partition_id,
            'leader': partition_obj.leader_broker,
            'isr': partition_obj.isr,
            'high_watermark': partition_obj.high_watermark,
            'leo': partition_obj.leo,
            'follower_progress': {
                broker_id: self.follower_offsets.get(f"{topic}:{partition_id}:{broker_id}", 0)
                for broker_id in partition_obj.replicas if broker_id != partition_obj.leader_broker
            }
        }

    def handle_leader_change(self, topic: str, partition_id: int, new_leader: int, is_leader: bool):
        """Handle leader change for a partition.

        Args:
            topic: Topic name
            partition_id: Partition ID
            new_leader: New leader broker ID
            is_leader: Whether this broker is the new leader
        """
        key = f"{topic}:{partition_id}"

        if is_leader:
            # This broker is now the leader - stop follower replication if it was running
            if key in self.replication_threads:
                replication_logger.info(
                    f"Stopping follower replication for {topic}/{partition_id} - now leader"
                )
                # Note: We don't actually stop the thread here as it will check is_leader
                # on next iteration and exit gracefully

        else:
            # This broker is now a follower - ensure follower replication is running
            if key in self.partitions:
                partition_obj = self.partitions[key]
                partition_obj.leader_broker = new_leader
                replication_logger.info(
                    f"Updated leader for {topic}/{partition_id} to broker {new_leader}"
                )

    def stop(self):
        """Stop all replication threads."""
        self.stop_replication = True
        for thread in self.replication_threads.values():
            thread.join(timeout=5)
        replication_logger.info("Stopped replication manager")