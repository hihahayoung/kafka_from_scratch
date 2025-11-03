"""Message format and structure."""

import time
import json
import hashlib
from typing import Optional, Dict, Any
from pydantic import BaseModel, Field

class Message(BaseModel):
    """Kafka message structure."""

    offset: Optional[int] = Field(default=None, description="Message offset in partition")
    timestamp: int = Field(default_factory=lambda: int(time.time() * 1000), description="Timestamp in milliseconds")
    key: Optional[str] = Field(default=None, description="Message key")
    value: str = Field(..., description="Message value")
    headers: Dict[str, str] = Field(default_factory=dict, description="Message headers")
    partition: Optional[int] = Field(default=None, description="Partition number")

    def calculate_checksum(self) -> str:
        """Calculate CRC checksum for message integrity."""
        content = f"{self.key}:{self.value}:{self.timestamp}"
        return hashlib.md5(content.encode()).hexdigest()

    def to_bytes(self) -> bytes:
        """Serialize message to bytes for storage."""
        return json.dumps(self.model_dump()).encode('utf-8')

    @classmethod
    def from_bytes(cls, data: bytes) -> 'Message':
        """Deserialize message from bytes."""
        return cls(**json.loads(data.decode('utf-8')))

    def to_log_format(self) -> str:
        """Convert to log file format."""
        data = self.model_dump()
        data['checksum'] = self.calculate_checksum()
        return json.dumps(data)

    @classmethod
    def from_log_format(cls, line: str) -> 'Message':
        """Parse from log file format."""
        data = json.loads(line)
        # Remove checksum as it's not part of the model
        data.pop('checksum', None)
        return cls(**data)

class ProducerRecord(BaseModel):
    """Record to be sent by producer."""

    topic: str = Field(..., description="Topic name")
    key: Optional[str] = Field(default=None, description="Message key")
    value: str = Field(..., description="Message value")
    partition: Optional[int] = Field(default=None, description="Target partition")
    headers: Dict[str, str] = Field(default_factory=dict, description="Message headers")

class ConsumerRecord(BaseModel):
    """Record returned to consumer."""

    topic: str = Field(..., description="Topic name")
    partition: int = Field(..., description="Partition number")
    offset: int = Field(..., description="Message offset")
    timestamp: int = Field(..., description="Timestamp in milliseconds")
    key: Optional[str] = Field(default=None, description="Message key")
    value: str = Field(..., description="Message value")
    headers: Dict[str, str] = Field(default_factory=dict, description="Message headers")