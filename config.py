# =============================================================================
# Centralized Configuration for Distributed Chat System
# =============================================================================
# Usage: Set NODE_ID environment variable before starting a server node.
#   e.g.  set NODE_ID=1   (Windows)
#         export NODE_ID=1 (Linux/Mac)
# =============================================================================

import os
import socket

# ---------------------------------------------------------------------------
# Node identity
# ---------------------------------------------------------------------------
NODE_ID = int(os.environ.get("NODE_ID", 1))

# ---------------------------------------------------------------------------
# Cluster topology — each entry: node_id -> (host, base_port)
# All nodes run on localhost with different ports for easy single-machine demo.
# For multi-machine setup, replace '127.0.0.1' with actual IPs.
# ---------------------------------------------------------------------------
NODES = {
    1: ("127.0.0.1", 10001),
    2: ("127.0.0.1", 10002),
    3: ("127.0.0.1", 10003),
}

# Derived addresses for the current node
MY_HOST, MY_PORT = NODES[NODE_ID]

# Election RPC port = base_port + 100
ELECTION_PORT_OFFSET = 100

# Replication RPC port = base_port + 200
REPLICATION_PORT_OFFSET = 200

# ---------------------------------------------------------------------------
# Kafka configuration
# ---------------------------------------------------------------------------
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC_CHAT = "chat-messages"
KAFKA_TOPIC_STATUS = "node-status"

# ---------------------------------------------------------------------------
# Heartbeat settings
# ---------------------------------------------------------------------------
HEARTBEAT_INTERVAL = 3        # seconds between heartbeat pings
HEARTBEAT_TIMEOUT = 9         # seconds before declaring a node dead

# ---------------------------------------------------------------------------
# Replication settings
# ---------------------------------------------------------------------------
REPLICATION_FACTOR = 2        # replicate each message to N peers

# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------
DASHBOARD_HOST = "0.0.0.0"
DASHBOARD_PORT = int(os.environ.get("DASHBOARD_PORT", 8080))

# ---------------------------------------------------------------------------
# Connection defaults (from original cluster/hosts.py)
# ---------------------------------------------------------------------------
BUFFER_SIZE = 4096
UNICODE = "utf-8"

# Multicast (kept for backward compat with original cluster module)
MULTICAST_IP = "224.0.0.0"
MULTICAST_PORT = 10000

# ---------------------------------------------------------------------------
# Helper: get own LAN IP (same logic as original hosts.py)
# ---------------------------------------------------------------------------
def get_local_ip():
    """Return the machine's LAN IP address."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"
