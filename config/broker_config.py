"""Broker configuration settings."""

import os
from typing import Dict, Any

class BrokerConfig:
    """Configuration for individual broker instances."""

    def __init__(self, broker_id: int):
        self.broker_id = broker_id
        self.port = 5000 + broker_id + 1  # Port 5001, 5002, 5003
        self.data_dir = f"data/broker_{broker_id}"
        self.host = "localhost"

        # Replication settings
        self.replica_lag_time_max_ms = 10000  # 10 seconds
        self.replica_fetch_interval_ms = 1000  # 1 second

        # Log settings
        self.log_segment_bytes = 1024 * 1024  # 1MB per segment
        self.log_retention_ms = 7 * 24 * 60 * 60 * 1000  # 7 days

        # Performance settings
        self.flush_interval_ms = 1000
        self.batch_size = 100

    def to_dict(self) -> Dict[str, Any]:
        """Convert config to dictionary."""
        return {
            'broker_id': self.broker_id,
            'host': self.host,
            'port': self.port,
            'data_dir': self.data_dir,
            'replica_lag_time_max_ms': self.replica_lag_time_max_ms,
            'replica_fetch_interval_ms': self.replica_fetch_interval_ms
        }

    def ensure_data_dir(self):
        """Ensure data directory exists."""
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(os.path.join(self.data_dir, "topics"), exist_ok=True)

# Pre-configured broker instances (0-based indexing)
BROKER_CONFIGS = {
    0: BrokerConfig(0),
    1: BrokerConfig(1),
    2: BrokerConfig(2)
}