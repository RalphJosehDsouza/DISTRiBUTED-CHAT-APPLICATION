import socket
import threading
import sys
import os

# Add parent dir to path so we can import config and kafka
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import NODES, NODE_ID
from election import BullyElection
from heartbeat import Heartbeat
from replication import Replication
from kafka_integration.producer import ChatProducer

class ChatServer:
    def __init__(self):
        self.node_id = NODE_ID
        self.host, self.port = NODES[self.node_id]
        
        self.clients = []
        self.producer = ChatProducer()
        
        self.election = BullyElection(self.on_leader_change)
        self.heartbeat = Heartbeat(self.election)
        self.replication = Replication(lambda: self.election.leader_id)
        
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((self.host, self.port))
        self.sock.listen(5)
        
    def on_leader_change(self, new_leader_id):
        print(f"[SERVER] Leader changed to Node {new_leader_id}")
        if new_leader_id != self.node_id and new_leader_id is not None:
            # Sync messages if I'm joining as a follower
            self.replication.sync_from_leader(new_leader_id)
            # disconnect clients since I'm not the leader anymore
            for c in self.clients:
                try: c.close()
                except: pass
            self.clients.clear()
            
    def start(self):
        self.election.start()
        self.heartbeat.start()
        self.replication.start()
        
        print(f"[SERVER] Node {self.node_id} listening for clients on {self.host}:{self.port}")
        threading.Thread(target=self._accept_clients, daemon=True).start()
        
        # Keep main thread alive
        try:
            while True:
                threading.Event().wait(1)
        except KeyboardInterrupt:
            print(f"\nNode {self.node_id} shutting down.")
            
    def _accept_clients(self):
        while True:
            try:
                conn, addr = self.sock.accept()
                if self.election.leader_id != self.node_id:
                    # Not leader, tell client to connect to leader
                    conn.send("NOT_LEADER".encode('utf-8'))
                    conn.close()
                    continue
                    
                print(f"[SERVER] Client {addr} connected.")
                self.clients.append(conn)
                
                # Send OK so client knows it's connected
                conn.send("OK\n".encode('utf-8'))
                
                # Send chat history
                history = "\n".join(self.replication.messages)
                if history:
                    conn.send((history + "\n").encode('utf-8'))
                    
                threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True).start()
            except Exception as e:
                pass
                
    def _handle_client(self, conn, addr):
        while True:
            try:
                data = conn.recv(1024).decode('utf-8')
                if not data:
                    break
                
                msg = data.strip()
                if msg:
                    formatted_msg = f"Client {addr[1]} says: {msg}"
                    print(formatted_msg)
                    
                    # 1. Replicate to followers
                    self.replication.replicate(formatted_msg)
                    
                    # 2. Publish to Kafka
                    self.producer.publish_message(f"Client {addr[1]}", msg, self.node_id)
                    
                    # 3. Broadcast to all clients
                    self._broadcast(formatted_msg)
            except:
                break
        
        print(f"[SERVER] Client {addr} disconnected.")
        if conn in self.clients:
            self.clients.remove(conn)
        conn.close()
        
    def _broadcast(self, msg):
        for c in self.clients:
            try:
                c.send((msg + "\n").encode('utf-8'))
            except:
                pass

if __name__ == "__main__":
    server = ChatServer()
    server.start()
