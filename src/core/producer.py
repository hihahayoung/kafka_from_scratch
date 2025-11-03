"""Producer client implementation."""

import requests
import json
from typing import Optional, Dict, Any, List
from src.core.message import ProducerRecord
from src.utils.logger import api_logger

class Producer:
    """Kafka producer client."""

    def __init__(self, broker_urls: List[str] = None):
        """Initialize producer.

        Args:
            broker_urls: List of broker URLs
        """
        self.broker_urls = broker_urls or ["http://localhost:5001"]
        self.current_broker_idx = 0

    def _get_next_broker(self) -> str:
        """Get next broker URL in round-robin fashion."""
        url = self.broker_urls[self.current_broker_idx]
        self.current_broker_idx = (self.current_broker_idx + 1) % len(self.broker_urls)
        return url

    def send(self, topic: str, value: str, key: Optional[str] = None,
            partition: Optional[int] = None,
            headers: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """Send a message to a topic.

        Args:
            topic: Topic name
            value: Message value
            key: Optional message key
            partition: Optional target partition
            headers: Optional message headers

        Returns:
            Response with offset and partition info
        """
        record = ProducerRecord(
            topic=topic,
            value=value,
            key=key,
            partition=partition,
            headers=headers or {}
        )

        # Try sending to brokers until success
        last_error = None
        for _ in range(len(self.broker_urls)):
            broker_url = self._get_next_broker()
            try:
                response = requests.post(
                    f"{broker_url}/api/v1/topics/{topic}/messages",
                    json=record.model_dump(),
                    headers={'Content-Type': 'application/json'}
                )

                if response.status_code == 200:
                    result = response.json()
                    api_logger.info(
                        f"Sent message to {topic}/{result.get('partition')} "
                        f"at offset {result.get('offset')}"
                    )
                    return result
                elif response.status_code == 404:
                    # Topic not found
                    raise Exception(f"Topic {topic} not found")
                else:
                    last_error = f"Broker returned {response.status_code}: {response.text}"

            except requests.exceptions.RequestException as e:
                last_error = str(e)
                api_logger.warning(f"Failed to send to {broker_url}: {e}")

        raise Exception(f"Failed to send message to any broker. Last error: {last_error}")

    def send_batch(self, topic: str, messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Send multiple messages in a batch.

        Args:
            topic: Topic name
            messages: List of message dictionaries

        Returns:
            List of responses with offset and partition info
        """
        results = []

        for msg in messages:
            result = self.send(
                topic=topic,
                value=msg.get('value'),
                key=msg.get('key'),
                partition=msg.get('partition'),
                headers=msg.get('headers')
            )
            results.append(result)

        return results

    def close(self):
        """Close the producer."""
        # In a real implementation, this would flush buffers, close connections, etc.
        pass