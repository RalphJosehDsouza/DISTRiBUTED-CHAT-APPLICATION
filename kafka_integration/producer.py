# =============================================================================
# Kafka Producer — publish chat messages and node status events
# =============================================================================

import json
import sys
import time
import uuid
import threading

from config import KAFKA_BROKER, KAFKA_TOPIC_CHAT, KAFKA_TOPIC_STATUS


class ChatProducer:
    """
    Wraps KafkaProducer to publish messages to Kafka topics.
    Falls back gracefully if Kafka is unavailable.
    """

    def __init__(self):
        self._producer = None
        self._lock = threading.Lock()
        self._connect()

    # ------------------------------------------------------------------
    def _connect(self):
        """Attempt to connect to Kafka broker."""
        try:
            from kafka import KafkaProducer
            self._producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=3,
                acks="all",
                request_timeout_ms=5000,
            )
            print(f"[KAFKA PRODUCER] Connected to broker {KAFKA_BROKER}", file=sys.stderr)
        except Exception as e:
            print(f"[KAFKA PRODUCER] Could not connect to Kafka: {e}", file=sys.stderr)
            self._producer = None

    # ------------------------------------------------------------------
    def publish_message(self, sender, content, node_id, msg_id=None):
        """
        Publish a chat message to the chat-messages topic.

        Args:
            sender:   username or address of the message sender
            content:  the chat message text
            node_id:  which server node handled this message
            msg_id:   unique message ID (auto-generated if not provided)
        """
        if msg_id is None:
            msg_id = str(uuid.uuid4())

        payload = {
            "msg_id": msg_id,
            "sender": str(sender),
            "content": content,
            "node_id": node_id,
            "timestamp": time.time(),
        }
        self._send(KAFKA_TOPIC_CHAT, payload)
        return msg_id

    # ------------------------------------------------------------------
    def publish_status(self, node_id, role, is_alive, leader_id=None, extra=None):
        """
        Publish a node-status event.

        Args:
            node_id:    the reporting node
            role:       'leader' or 'follower'
            is_alive:   True/False
            leader_id:  current known leader
            extra:      dict of optional extra info
        """
        payload = {
            "node_id": node_id,
            "role": role,
            "is_alive": is_alive,
            "leader_id": leader_id,
            "timestamp": time.time(),
        }
        if extra:
            payload.update(extra)
        self._send(KAFKA_TOPIC_STATUS, payload)

    # ------------------------------------------------------------------
    def _send(self, topic, payload):
        """Send payload to a Kafka topic, with fallback on failure."""
        with self._lock:
            if self._producer is None:
                self._connect()
            if self._producer is None:
                return  # Kafka unavailable — skip silently

            try:
                self._producer.send(topic, value=payload)
                self._producer.flush(timeout=3)
            except Exception as e:
                print(f"[KAFKA PRODUCER] Send failed: {e}", file=sys.stderr)
                self._producer = None

    # ------------------------------------------------------------------
    def close(self):
        """Flush and close the producer."""
        with self._lock:
            if self._producer:
                try:
                    self._producer.flush(timeout=5)
                    self._producer.close(timeout=5)
                except Exception:
                    pass
                self._producer = None
