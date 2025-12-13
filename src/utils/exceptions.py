"""Custom exceptions for the Kafka-like system."""

class KafkaException(Exception):
    """Base exception for Kafka-like system."""
    pass

class TopicNotFoundException(KafkaException):
    """Topic not found."""
    pass

class PartitionNotFoundException(KafkaException):
    """Partition not found."""
    pass

class BrokerNotFoundException(KafkaException):
    """Broker not found."""
    pass

class ReplicationException(KafkaException):
    """Replication error."""
    pass

class OffsetOutOfRangeException(KafkaException):
    """Offset is out of range."""
    pass

class NotLeaderException(KafkaException):
    """Operation attempted on non-leader replica."""
    pass

class ISRException(KafkaException):
    """In-sync replica error."""
    pass

class NotEnoughReplicasException(KafkaException):
    """Raised when there aren't enough in-sync replicas to accept writes."""
    pass