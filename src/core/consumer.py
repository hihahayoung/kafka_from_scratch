"""Consumer client implementation."""

import requests
import time
from typing import List, Dict, Any, Optional
from src.core.message import ConsumerRecord
from src.utils.logger import api_logger

class Consumer:
    """Kafka consumer client."""

    def __init__(self, broker_urls: List[str] = None):
        """Initialize consumer.

        Args:
            broker_urls: List of broker URLs
        """
        self.broker_urls = broker_urls or ["http://localhost:5001"]
        self.current_broker_idx = 0
        self.offsets = {}  # Track offsets per topic/partition

    def _get_next_broker(self) -> str:
        """Get next broker URL in round-robin fashion."""
        url = self.broker_urls[self.current_broker_idx]
        self.current_broker_idx = (self.current_broker_idx + 1) % len(self.broker_urls)
        return url

    def fetch(self, topic: str, partition: Optional[int] = None,
             offset: Optional[int] = None, max_messages: int = 10) -> List[ConsumerRecord]:
        """Fetch messages from a topic.

        Args:
            topic: Topic name
            partition: Specific partition to read from
            offset: Starting offset (default: 0)
            max_messages: Maximum number of messages to fetch

        Returns:
            List of ConsumerRecord objects
        """
        # Determine offset
        if offset is None:
            key = f"{topic}:{partition if partition is not None else 'all'}"
            offset = self.offsets.get(key, 0)

        # Try fetching from brokers
        last_error = None
        for _ in range(len(self.broker_urls)):
            broker_url = self._get_next_broker()
            try:
                # Build request URL
                if partition is not None:
                    url = f"{broker_url}/api/v1/topics/{topic}/partitions/{partition}/messages"
                else:
                    url = f"{broker_url}/api/v1/topics/{topic}/messages"

                params = {
                    'offset': offset,
                    'limit': max_messages
                }

                response = requests.get(url, params=params)

                if response.status_code == 200:
                    data = response.json()
                    messages = data.get('messages', [])

                    # Convert to ConsumerRecord objects
                    records = []
                    for msg in messages:
                        record = ConsumerRecord(**msg)
                        records.append(record)

                        # Update offset tracking
                        key = f"{topic}:{record.partition}"
                        self.offsets[key] = record.offset + 1

                    api_logger.info(
                        f"Fetched {len(records)} messages from {topic} "
                        f"starting at offset {offset}"
                    )
                    return records

                elif response.status_code == 404:
                    raise Exception(f"Topic {topic} not found")
                else:
                    last_error = f"Broker returned {response.status_code}: {response.text}"

            except requests.exceptions.RequestException as e:
                last_error = str(e)
                api_logger.warning(f"Failed to fetch from {broker_url}: {e}")

        raise Exception(f"Failed to fetch from any broker. Last error: {last_error}")

    def poll(self, topic: str, partition: Optional[int] = None,
            timeout_ms: int = 1000, max_messages: int = 10) -> List[ConsumerRecord]:
        """Poll for new messages.

        Args:
            topic: Topic name
            partition: Specific partition to poll
            timeout_ms: Polling timeout in milliseconds
            max_messages: Maximum messages to fetch

        Returns:
            List of ConsumerRecord objects
        """
        start_time = time.time() * 1000
        messages = []

        while (time.time() * 1000 - start_time) < timeout_ms:
            try:
                messages = self.fetch(topic, partition, max_messages=max_messages)
                if messages:
                    return messages
            except Exception as e:
                api_logger.debug(f"Poll attempt failed: {e}")

            # Sleep briefly before next attempt
            time.sleep(0.1)

        return messages

    def commit_offset(self, topic: str, partition: int, offset: int):
        """Commit consumer offset.

        Args:
            topic: Topic name
            partition: Partition number
            offset: Offset to commit
        """
        key = f"{topic}:{partition}"
        self.offsets[key] = offset
        api_logger.debug(f"Committed offset {offset} for {topic}/{partition}")

    def reset_offset(self, topic: str, partition: Optional[int] = None, offset: int = 0):
        """Reset consumer offset.

        Args:
            topic: Topic name
            partition: Partition number (None for all)
            offset: New offset position
        """
        if partition is not None:
            key = f"{topic}:{partition}"
            self.offsets[key] = offset
        else:
            # Reset all partitions for this topic
            keys_to_reset = [k for k in self.offsets.keys() if k.startswith(f"{topic}:")]
            for key in keys_to_reset:
                self.offsets[key] = offset

        api_logger.info(f"Reset offset for {topic}/{partition} to {offset}")

    def get_current_offset(self, topic: str, partition: int) -> int:
        """Get current offset position.

        Args:
            topic: Topic name
            partition: Partition number

        Returns:
            Current offset
        """
        key = f"{topic}:{partition}"
        return self.offsets.get(key, 0)

    def close(self):
        """Close the consumer."""
        # In a real implementation, this would close connections, etc.
        pass