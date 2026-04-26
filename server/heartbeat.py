import socket
import threading
import time
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import NODES, NODE_ID, HEARTBEAT_INTERVAL

class Heartbeat:
    def __init__(self, election_module):
        self.election = election_module
        self.node_id = NODE_ID
        self.running = True
        self.missed_heartbeats = 0
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        host, base_port = NODES[self.node_id]
        self.port = base_port + 300 # Heartbeat port offset
        self.sock.bind((host, self.port))
        self.sock.settimeout(1.0)
    
    def start(self):
        threading.Thread(target=self._listen, daemon=True).start()
        threading.Thread(target=self._send_pings, daemon=True).start()
        
    def _listen(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(1024)
                msg = data.decode('utf-8')
                if msg.startswith("PING"):
                    _, sender_id = msg.split()
                    sender_id = int(sender_id)
                    if sender_id == self.election.leader_id:
                        self.missed_heartbeats = 0
                elif msg == "STATUS":
                    # For dashboard
                    status = "LEADER" if self.election.leader_id == self.node_id else "FOLLOWER"
                    if self.election.leader_id is None or str(self.election.leader_id) == "None":
                        status = "ELECTION"
                    self.sock.sendto(f"{status} {self.election.leader_id}".encode('utf-8'), addr)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
                
    def _send_pings(self):
        while self.running:
            time.sleep(HEARTBEAT_INTERVAL)
            leader_id = self.election.leader_id
            
            if leader_id == self.node_id:
                # Leader broadcasts to all
                for nid in NODES:
                    if nid != self.node_id:
                        self._send_ping(nid, self.node_id)
            elif leader_id is not None:
                # Follower waits for leader's ping
                self.missed_heartbeats += 1
                if self.missed_heartbeats >= 3:
                    print(f"[HEARTBEAT] Missed 3 heartbeats from leader {leader_id}. Triggering election.")
                    self.election.leader_id = None
                    self.election.start_election()
                    self.missed_heartbeats = 0
                    
    def _send_ping(self, target_id, my_id):
        try:
            target_host, target_base_port = NODES[target_id]
            target_port = target_base_port + 300
            self.sock.sendto(f"PING {my_id}".encode('utf-8'), (target_host, target_port))
        except:
            pass
