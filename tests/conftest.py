"""Pytest configuration and fixtures."""

import pytest
import tempfile
import shutil
import os
import sys
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.broker.broker import Broker
from src.core.topic import Topic, TopicManager
from src.storage.partition import Partition
from src.storage.log_segment import LogSegment
from src.core.message import Message
from config.broker_config import BrokerConfig

@pytest.fixture
def temp_data_dir():
    """Create a temporary data directory."""
    temp_dir = tempfile.mkdtemp()
    yield temp_dir
    # Clean up after test
    shutil.rmtree(temp_dir, ignore_errors=True)

@pytest.fixture
def broker_config(temp_data_dir):
    """Create a broker configuration with temp directory."""
    config = BrokerConfig(0)  # Using broker 0
    config.data_dir = temp_data_dir
    return config

@pytest.fixture
def broker(broker_config):
    """Create a broker instance."""
    return Broker(broker_config)

@pytest.fixture
def topic_manager(temp_data_dir):
    """Create a topic manager."""
    return TopicManager(broker_id=0, data_dir=temp_data_dir)

@pytest.fixture
def log_segment(temp_data_dir):
    """Create a log segment."""
    log_path = os.path.join(temp_data_dir, "test.log")
    return LogSegment(base_offset=0, file_path=log_path)

@pytest.fixture
def sample_message():
    """Create a sample message."""
    return Message(
        key="test-key",
        value="test-value",
        headers={"header1": "value1"}
    )

@pytest.fixture
def partition(temp_data_dir):
    """Create a partition."""
    return Partition(
        topic="test-topic",
        partition_id=0,
        data_dir=temp_data_dir,
        is_leader=True,
        leader_broker=0,
        replicas=[0, 1, 2]
    )