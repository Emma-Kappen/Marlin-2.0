"""
Kafka Streaming Module
Handles real-time data streaming using Apache Kafka.
"""

import logging
import json
from typing import Dict, Any, Callable, Optional, List
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError
import threading

logger = logging.getLogger(__name__)


class KafkaProducerManager:
    """Manage Kafka producers for publishing data."""

    def __init__(self, bootstrap_servers: List[str] = None):
        """
        Initialize Kafka producer.
        
        Args:
            bootstrap_servers: List of Kafka broker addresses
        """
        if bootstrap_servers is None:
            bootstrap_servers = ["localhost:9092"]

        self.bootstrap_servers = bootstrap_servers
        self.producer = None
        self._connect()

    def _connect(self):
        """Connect to Kafka broker."""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3
            )
            logger.info(f"Connected to Kafka: {self.bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {str(e)}")
            self.producer = None

    def publish_message(self, topic: str, data: Dict[str, Any],
                       key: Optional[str] = None) -> bool:
        """
        Publish a message to Kafka topic.
        
        Args:
            topic: Kafka topic name
            data: Data to publish (will be JSON serialized)
            key: Optional message key
            
        Returns:
            True if successful, False otherwise
        """
        if not self.producer:
            logger.error("Kafka producer not connected")
            return False

        try:
            future = self.producer.send(
                topic,
                value=data,
                key=key.encode('utf-8') if key else None
            )

            # Wait for send to complete
            record_metadata = future.get(timeout=10)

            logger.info(
                f"Published to {record_metadata.topic} "
                f"partition {record_metadata.partition} "
                f"offset {record_metadata.offset}"
            )
            return True

        except KafkaError as e:
            logger.error(f"Error publishing to Kafka: {str(e)}")
            return False

    def publish_batch(self, topic: str, messages: List[Dict[str, Any]]) -> int:
        """
        Publish multiple messages to Kafka topic.
        
        Args:
            topic: Kafka topic name
            messages: List of messages to publish
            
        Returns:
            Number of successfully published messages
        """
        success_count = 0
        for msg in messages:
            if self.publish_message(topic, msg):
                success_count += 1

        logger.info(f"Published {success_count}/{len(messages)} messages to {topic}")
        return success_count

    def close(self):
        """Close Kafka connection."""
        if self.producer:
            self.producer.flush()
            self.producer.close()
            logger.info("Kafka producer closed")


class KafkaConsumerManager:
    """Manage Kafka consumers for consuming data."""

    def __init__(self, bootstrap_servers: List[str] = None,
                 group_id: str = "marlin-ingestion"):
        """
        Initialize Kafka consumer.
        
        Args:
            bootstrap_servers: List of Kafka broker addresses
            group_id: Consumer group ID
        """
        if bootstrap_servers is None:
            bootstrap_servers = ["localhost:9092"]

        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.consumer = None
        self._connect()

    def _connect(self):
        """Connect to Kafka broker."""
        try:
            self.consumer = KafkaConsumer(
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='earliest',
                enable_auto_commit=True
            )
            logger.info(f"Connected consumer to Kafka: {self.bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {str(e)}")
            self.consumer = None

    def consume_messages(self, topics: List[str], callback: Callable,
                        timeout_ms: int = 1000, max_messages: Optional[int] = None):
        """
        Consume messages from Kafka topics.
        
        Args:
            topics: List of topic names to subscribe to
            callback: Function to process each message
            timeout_ms: Poll timeout in milliseconds
            max_messages: Maximum messages to consume (None = infinite)
        """
        if not self.consumer:
            logger.error("Kafka consumer not connected")
            return

        try:
            self.consumer.subscribe(topics)
            logger.info(f"Subscribed to topics: {topics}")

            message_count = 0
            while True:
                messages = self.consumer.poll(timeout_ms=timeout_ms)

                if not messages:
                    continue

                for topic_partition, records in messages.items():
                    for message in records:
                        try:
                            callback(message.value)
                            message_count += 1

                            if max_messages and message_count >= max_messages:
                                return

                        except Exception as e:
                            logger.error(f"Error processing message: {str(e)}")

        except Exception as e:
            logger.error(f"Error consuming messages: {str(e)}")

    def consume_messages_threaded(self, topics: List[str], callback: Callable,
                                 timeout_ms: int = 1000):
        """
        Consume messages in a separate thread.
        
        Args:
            topics: List of topic names to subscribe to
            callback: Function to process each message
            timeout_ms: Poll timeout in milliseconds
            
        Returns:
            Thread object
        """
        thread = threading.Thread(
            target=self.consume_messages,
            args=(topics, callback),
            kwargs={"timeout_ms": timeout_ms}
        )
        thread.daemon = True
        thread.start()
        logger.info(f"Started consumer thread for topics: {topics}")
        return thread

    def close(self):
        """Close Kafka connection."""
        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")


class KafkaManager:
    """Unified Kafka manager for both producing and consuming."""

    def __init__(self, bootstrap_servers: List[str] = None,
                 group_id: str = "marlin-ingestion"):
        """
        Initialize Kafka manager.
        
        Args:
            bootstrap_servers: List of Kafka broker addresses
            group_id: Consumer group ID
        """
        self.producer = KafkaProducerManager(bootstrap_servers)
        self.consumer = KafkaConsumerManager(bootstrap_servers, group_id)

    def close(self):
        """Close all Kafka connections."""
        self.producer.close()
        self.consumer.close()
