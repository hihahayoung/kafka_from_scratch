"""Consumer Group Coordinator configuration."""

from typing import List


class ConsumerGroupConfig:
    """Configuration for Consumer Group Coordinator."""

    def __init__(self):
        # Coordinator settings
        self.coordinator_host = "localhost"
        self.coordinator_port = 6001

        # Session management
        self.session_timeout_ms = 60000  # 60 seconds - max time between heartbeats
        self.heartbeat_interval_ms = 3000  # 3 seconds - recommended heartbeat frequency
        self.rebalance_timeout_ms = 120000  # 120 seconds - max time to complete rebalance

        # Assignment strategy
        self.default_assignor = "range"  # "range" or "roundrobin"

        # Offset management
        self.auto_commit_enabled = True
        self.auto_commit_interval_ms = 5000  # 5 seconds

        # Broker URLs for offset storage and topic metadata
        self.broker_urls = [
            "http://localhost:5001",
            "http://localhost:5002",
            "http://localhost:5003"
        ]

    def get_broker_urls(self) -> List[str]:
        """Get all broker URLs."""
        return self.broker_urls

    def to_dict(self) -> dict:
        """Convert config to dictionary."""
        return {
            'coordinator_host': self.coordinator_host,
            'coordinator_port': self.coordinator_port,
            'session_timeout_ms': self.session_timeout_ms,
            'heartbeat_interval_ms': self.heartbeat_interval_ms,
            'rebalance_timeout_ms': self.rebalance_timeout_ms,
            'default_assignor': self.default_assignor,
            'auto_commit_enabled': self.auto_commit_enabled,
            'auto_commit_interval_ms': self.auto_commit_interval_ms,
            'broker_urls': self.broker_urls
        }


# Global consumer group configuration
CONSUMER_GROUP_CONFIG = ConsumerGroupConfig()
