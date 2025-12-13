"""Data models for Consumer Groups."""

from enum import Enum
from typing import Dict, List, Optional, Set, Any
from pydantic import BaseModel, Field
import time
import uuid


class GroupState(str, Enum):
    """Consumer group state."""
    EMPTY = "empty"  # No members
    PREPARING_REBALANCE = "preparing_rebalance"  # Waiting for members to rejoin
    COMPLETING_REBALANCE = "completing_rebalance"  # Syncing assignments
    STABLE = "stable"  # Normal operation
    DEAD = "dead"  # Group is being removed


class ConsumerMember(BaseModel):
    """A consumer member within a group."""
    member_id: str  # Unique ID (consumer_id + UUID suffix)
    consumer_id: str  # Client-provided ID
    group_id: str  # Consumer group ID
    subscribed_topics: List[str] = Field(default_factory=list)
    assigned_partitions: Dict[str, List[int]] = Field(default_factory=dict)  # topic -> [partition_ids]
    last_heartbeat: float = Field(default_factory=time.time)
    join_time: float = Field(default_factory=time.time)
    generation_id: int = 0

    @classmethod
    def create(cls, consumer_id: str, group_id: str, topics: List[str]) -> "ConsumerMember":
        """Create a new consumer member with a unique ID."""
        member_id = f"{consumer_id}-{uuid.uuid4().hex[:8]}"
        return cls(
            member_id=member_id,
            consumer_id=consumer_id,
            group_id=group_id,
            subscribed_topics=topics
        )

    def update_heartbeat(self):
        """Update last heartbeat timestamp."""
        self.last_heartbeat = time.time()

    def is_expired(self, session_timeout_ms: int) -> bool:
        """Check if this member's session has expired."""
        elapsed_ms = (time.time() - self.last_heartbeat) * 1000
        return elapsed_ms > session_timeout_ms


class ConsumerGroup(BaseModel):
    """A consumer group."""
    group_id: str
    state: GroupState = GroupState.EMPTY
    generation_id: int = 0
    leader_id: Optional[str] = None  # First member to join becomes leader
    members: Dict[str, ConsumerMember] = Field(default_factory=dict)  # member_id -> ConsumerMember
    subscribed_topics: Set[str] = Field(default_factory=set)
    protocol_type: str = "consumer"

    def add_member(self, member: ConsumerMember) -> None:
        """Add a member to the group."""
        self.members[member.member_id] = member
        self.subscribed_topics.update(member.subscribed_topics)

        # First member becomes leader
        if self.leader_id is None:
            self.leader_id = member.member_id

    def remove_member(self, member_id: str) -> Optional[ConsumerMember]:
        """Remove a member from the group."""
        member = self.members.pop(member_id, None)

        # Update leader if necessary
        if member_id == self.leader_id:
            if self.members:
                self.leader_id = next(iter(self.members.keys()))
            else:
                self.leader_id = None

        # Update subscribed topics
        if member:
            self._recalculate_subscribed_topics()

        return member

    def _recalculate_subscribed_topics(self):
        """Recalculate the union of all subscribed topics."""
        self.subscribed_topics = set()
        for m in self.members.values():
            self.subscribed_topics.update(m.subscribed_topics)

    def get_member(self, member_id: str) -> Optional[ConsumerMember]:
        """Get a member by ID."""
        return self.members.get(member_id)

    def increment_generation(self) -> int:
        """Increment and return the generation ID."""
        self.generation_id += 1
        return self.generation_id

    def is_empty(self) -> bool:
        """Check if the group has no members."""
        return len(self.members) == 0

    def get_all_member_ids(self) -> List[str]:
        """Get all member IDs sorted alphabetically."""
        return sorted(self.members.keys())

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for API responses."""
        return {
            'group_id': self.group_id,
            'state': self.state.value,
            'generation_id': self.generation_id,
            'leader_id': self.leader_id,
            'member_count': len(self.members),
            'members': [
                {
                    'member_id': m.member_id,
                    'consumer_id': m.consumer_id,
                    'subscribed_topics': m.subscribed_topics,
                    'assigned_partitions': m.assigned_partitions
                }
                for m in self.members.values()
            ],
            'subscribed_topics': list(self.subscribed_topics)
        }


class CommittedOffset(BaseModel):
    """A committed offset for a consumer group."""
    group_id: str
    topic: str
    partition: int
    offset: int
    commit_timestamp: float = Field(default_factory=time.time)
    metadata: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            'group_id': self.group_id,
            'topic': self.topic,
            'partition': self.partition,
            'offset': self.offset,
            'commit_timestamp': self.commit_timestamp,
            'metadata': self.metadata
        }


class JoinGroupRequest(BaseModel):
    """Request to join a consumer group."""
    consumer_id: str
    topics: List[str]


class JoinGroupResponse(BaseModel):
    """Response from joining a consumer group."""
    member_id: str
    generation_id: int
    leader_id: str
    members: List[str]  # List of all member IDs


class SyncGroupRequest(BaseModel):
    """Request to sync with a consumer group."""
    member_id: str
    generation_id: int
    assignment: Optional[Dict[str, Dict[str, List[int]]]] = None  # member_id -> topic -> partitions


class SyncGroupResponse(BaseModel):
    """Response from syncing with a consumer group."""
    assignment: Dict[str, List[int]]  # topic -> partitions for this member
    generation_id: int


class HeartbeatRequest(BaseModel):
    """Heartbeat request."""
    member_id: str
    generation_id: int


class HeartbeatResponse(BaseModel):
    """Heartbeat response."""
    status: str  # "ok" or "rebalance"
    generation_id: Optional[int] = None  # Current generation (useful for rebalance)


class LeaveGroupRequest(BaseModel):
    """Request to leave a consumer group."""
    member_id: str


class LeaveGroupResponse(BaseModel):
    """Response from leaving a consumer group."""
    status: str


class OffsetCommitRequest(BaseModel):
    """Request to commit offsets."""
    offsets: Dict[str, Dict[int, int]]  # topic -> partition -> offset


class OffsetFetchResponse(BaseModel):
    """Response containing fetched offsets."""
    offsets: Dict[str, Dict[int, int]]  # topic -> partition -> offset
