# Fault-Tolerant Distributed Chat System

A real-world distributed chat application where multiple server nodes handle client messages. 
If the primary (leader) node crashes, the system automatically elects a new leader and continues working without data loss. 

This covers:
- **Communication**: Apache Kafka / TCP sockets
- **Synchronization**: Bully Election Algorithm
- **Fault Tolerance**: UDP Heartbeat + TCP Replication

## Project Structure

```text
distributed-chat/
  server/
    server.py        # Main server node, handles clients, forwards to Kafka
    election.py      # Bully election algorithm
    heartbeat.py     # Sends/receives heartbeats, detects crashed nodes
    replication.py   # Replicates messages to peer nodes
  client/
    client.py        # Chat client that connects to leader node
  kafka_integration/
    producer.py      # Publishes messages to Kafka topic
    consumer.py      # Consumes messages from Kafka
  dashboard/
    dashboard.py     # Prints live node status and current leader
  config.py          # Node IDs, ports, Kafka broker config
```

## Setup Instructions

1. **Install Python dependencies:**
   ```bash
   pip install kafka-python
   ```

2. **Start Zookeeper & Kafka Broker:**
   Download and extract Apache Kafka. Then open two terminals in the Kafka directory:
   ```bash
   # Terminal 1: Start Zookeeper
   bin/windows/zookeeper-server-start.bat config/zookeeper.properties

   # Terminal 2: Start Kafka
   bin/windows/kafka-server-start.bat config/server.properties
   ```

3. **Start 3 Server Nodes:**
   Open 3 separate terminals in this project directory:
   ```bash
   # Terminal 1: Node 1
   set NODE_ID=1
   python server/server.py

   # Terminal 2: Node 2
   set NODE_ID=2
   python server/server.py

   # Terminal 3: Node 3
   set NODE_ID=3
   python server/server.py
   ```

4. **Start the Dashboard:**
   Open a new terminal:
   ```bash
   python dashboard/dashboard.py
   ```

5. **Start Clients:**
   Open one or more terminals for chatting:
   ```bash
   python client/client.py
   ```

## Demo Scenario to Test

1. **Start all components**: 3 nodes, dashboard, and 2 clients. The node with the highest ID (Node 3) will be elected as the initial leader.
2. **Chat**: Send messages from the clients. It works normally and messages are replicated and pushed to Kafka.
3. **Crash the Leader**: Go to the terminal for Node 3 and press `Ctrl+C`.
4. **Automatic Failover**:
   - The `heartbeat` module detects the crash.
   - The `election` module runs the Bully algorithm.
   - Node 2 becomes the new leader.
   - The dashboard updates automatically.
5. **Reconnect**: Clients will briefly lose connection and seamlessly reconnect to the new leader (Node 2). They receive the full chat history instantly via replication.
6. **Recovery**: Restart Node 3. It will detect Node 2 as the leader, join as a follower, and sync the chat history from Node 2.