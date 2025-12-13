"""Server-side offset storage for consumer groups."""

import os
import json
import threading
from typing import Dict, Optional, Any
from src.utils.logger import storage_logger


class OffsetStore:
    """Stores committed offsets for consumer groups."""

    def __init__(self, data_dir: str):
        """Initialize offset store.

        Args:
            data_dir: Base data directory for this broker
        """
        self.data_dir = os.path.join(data_dir, 'consumer_offsets')
        self.lock = threading.RLock()

        # In-memory cache: group_id -> topic -> partition -> offset
        self.offsets: Dict[str, Dict[str, Dict[int, int]]] = {}

        self._ensure_directory()
        self._load_offsets()

    def _ensure_directory(self):
        """Ensure offset storage directory exists."""
        os.makedirs(self.data_dir, exist_ok=True)

    def _get_group_file_path(self, group_id: str) -> str:
        """Get the file path for a group's offsets."""
        return os.path.join(self.data_dir, f"{group_id}.json")

    def _load_offsets(self):
        """Load all offsets from disk."""
        if not os.path.exists(self.data_dir):
            return

        for filename in os.listdir(self.data_dir):
            if filename.endswith('.json'):
                group_id = filename[:-5]  # Remove .json
                file_path = self._get_group_file_path(group_id)
                try:
                    with open(file_path, 'r') as f:
                        self.offsets[group_id] = json.load(f)
                    storage_logger.debug(f"Loaded offsets for group {group_id}")
                except (json.JSONDecodeError, IOError) as e:
                    storage_logger.warning(f"Failed to load offsets for {group_id}: {e}")

    def _save_group_offsets(self, group_id: str):
        """Save offsets for a group to disk."""
        file_path = self._get_group_file_path(group_id)
        try:
            with open(file_path, 'w') as f:
                json.dump(self.offsets.get(group_id, {}), f, indent=2)
            storage_logger.debug(f"Saved offsets for group {group_id}")
        except IOError as e:
            storage_logger.error(f"Failed to save offsets for {group_id}: {e}")

    def commit(self, group_id: str, topic: str, partition: int, offset: int,
               metadata: Optional[str] = None) -> None:
        """Commit an offset for a consumer group.

        Args:
            group_id: Consumer group ID
            topic: Topic name
            partition: Partition number
            offset: Offset to commit
            metadata: Optional metadata
        """
        with self.lock:
            if group_id not in self.offsets:
                self.offsets[group_id] = {}
            if topic not in self.offsets[group_id]:
                self.offsets[group_id][topic] = {}

            self.offsets[group_id][topic][partition] = offset
            self._save_group_offsets(group_id)

            storage_logger.info(
                f"Committed offset {offset} for {group_id}/{topic}/{partition}"
            )

    def commit_batch(self, group_id: str, offsets: Dict[str, Dict[int, int]]) -> None:
        """Commit multiple offsets at once.

        Args:
            group_id: Consumer group ID
            offsets: Dict of topic -> partition -> offset
        """
        with self.lock:
            if group_id not in self.offsets:
                self.offsets[group_id] = {}

            for topic, partitions in offsets.items():
                if topic not in self.offsets[group_id]:
                    self.offsets[group_id][topic] = {}
                for partition, offset in partitions.items():
                    # Handle both string and int keys from JSON
                    part_id = int(partition)
                    self.offsets[group_id][topic][part_id] = offset

            self._save_group_offsets(group_id)
            storage_logger.info(f"Batch committed offsets for group {group_id}")

    def fetch(self, group_id: str, topic: str, partition: int) -> Optional[int]:
        """Fetch committed offset for a group/topic/partition.

        Args:
            group_id: Consumer group ID
            topic: Topic name
            partition: Partition number

        Returns:
            Committed offset or None if not found
        """
        with self.lock:
            return self.offsets.get(group_id, {}).get(topic, {}).get(partition)

    def fetch_all(self, group_id: str) -> Dict[str, Dict[int, int]]:
        """Fetch all committed offsets for a group.

        Args:
            group_id: Consumer group ID

        Returns:
            Dict of topic -> partition -> offset
        """
        with self.lock:
            return self.offsets.get(group_id, {}).copy()

    def fetch_for_topics(self, group_id: str, topics: list) -> Dict[str, Dict[int, int]]:
        """Fetch committed offsets for specific topics.

        Args:
            group_id: Consumer group ID
            topics: List of topic names

        Returns:
            Dict of topic -> partition -> offset
        """
        with self.lock:
            result = {}
            group_offsets = self.offsets.get(group_id, {})
            for topic in topics:
                if topic in group_offsets:
                    result[topic] = group_offsets[topic].copy()
            return result

    def delete_group(self, group_id: str) -> None:
        """Delete all offsets for a group.

        Args:
            group_id: Consumer group ID
        """
        with self.lock:
            if group_id in self.offsets:
                del self.offsets[group_id]

            file_path = self._get_group_file_path(group_id)
            if os.path.exists(file_path):
                os.remove(file_path)
                storage_logger.info(f"Deleted offsets for group {group_id}")

    def list_groups(self) -> list:
        """List all consumer groups with stored offsets.

        Returns:
            List of group IDs
        """
        with self.lock:
            return list(self.offsets.keys())

    def get_stats(self) -> Dict[str, Any]:
        """Get statistics about stored offsets.

        Returns:
            Dictionary with stats
        """
        with self.lock:
            total_offsets = 0
            for group_offsets in self.offsets.values():
                for topic_offsets in group_offsets.values():
                    total_offsets += len(topic_offsets)

            return {
                'groups_count': len(self.offsets),
                'total_offsets': total_offsets
            }
