"""Cluster-wide configuration."""

from typing import List, Dict, Any

class ClusterConfig:
    """Cluster-wide configuration settings."""

    def __init__(self):
        self.brokers = [0, 1, 2]  # 0-based broker IDs
        self.default_replication_factor = 3
        self.default_num_partitions = 1
        self.min_insync_replicas = 2 # Minimum number of replicas that must be in sync for a partition to be considered in-sync

        # Controller placeholder config
        self.controller_enabled = False
        self.controller_broker_id = 0  # Placeholder

        # Consumer group placeholder config
        self.consumer_groups_enabled = False

    def get_broker_urls(self) -> List[str]:
        """Get all broker URLs."""
        return [f"http://localhost:{5001 + broker_id}" for broker_id in self.brokers]

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            'brokers': self.brokers,
            'default_replication_factor': self.default_replication_factor,
            'default_num_partitions': self.default_num_partitions,
            'min_insync_replicas': self.min_insync_replicas,
            'controller_enabled': self.controller_enabled,
            'consumer_groups_enabled': self.consumer_groups_enabled
        }

# Global cluster configuration
CLUSTER_CONFIG = ClusterConfig()