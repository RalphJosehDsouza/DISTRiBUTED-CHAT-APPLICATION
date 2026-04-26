# =============================================================================
# Kafka Consumer — consume chat messages and node status events
# =============================================================================

import json
import sys
import threading
import time

from config import KAFKA_BROKER, NODE_ID


class ChatConsumer:
    """
    Wraps KafkaConsumer to subscribe to Kafka topics.
    Runs the consume loop in a background daemon thread.
    Falls back gracefully if Kafka is unavailable.
    """

    def __init__(self):
        self._threads = []

    # ------------------------------------------------------------------
    def start_consuming(self, topic, callback, group_id=None):
        """
        Subscribe to *topic* and call *callback(message_dict)* for each
        message, running in a background daemon thread.

        Args:
            topic:    Kafka topic name
            callback: callable(dict) invoked for every consumed message
            group_id: consumer group (defaults to node-specific group)
        """
        if group_id is None:
            group_id = f"chat-node-{NODE_ID}"

        t = threading.Thread(
            target=self._consume_loop,
            args=(topic, callback, group_id),
            daemon=True,
        )
        t.start()
        self._threads.append(t)
        print(f"[KAFKA CONSUMER] Subscribed to '{topic}' (group={group_id})", file=sys.stderr)

    # ------------------------------------------------------------------
    def _consume_loop(self, topic, callback, group_id):
        """Internal loop — retries connection indefinitely."""
        while True:
            try:
                from kafka import KafkaConsumer as KC

                consumer = KC(
                    topic,
                    bootstrap_servers=KAFKA_BROKER,
                    group_id=group_id,
                    auto_offset_reset="earliest",
                    enable_auto_commit=True,
                    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                    consumer_timeout_ms=-1,       # block forever
                    session_timeout_ms=10000,
                    request_timeout_ms=15000,
                )
                print(f"[KAFKA CONSUMER] Connected — consuming '{topic}'", file=sys.stderr)

                for record in consumer:
                    try:
                        callback(record.value)
                    except Exception as e:
                        print(f"[KAFKA CONSUMER] Callback error: {e}", file=sys.stderr)

            except Exception as e:
                print(f"[KAFKA CONSUMER] Connection failed ({e}), retrying in 5s…", file=sys.stderr)
                time.sleep(5)
