import socket
import threading
import time
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import NODES, NODE_ID, ELECTION_PORT_OFFSET

class BullyElection:
    def __init__(self, on_leader_change):
        self.node_id = NODE_ID
        self.leader_id = None
        self.on_leader_change = on_leader_change
        self.in_election = False
        self.running = True
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        host, base_port = NODES[self.node_id]
        self.port = base_port + ELECTION_PORT_OFFSET
        self.sock.bind((host, self.port))
        self.sock.settimeout(1.0)
    
    def start(self):
        t = threading.Thread(target=self._listen, daemon=True)
        t.start()
        # On startup, trigger election
        threading.Thread(target=self.start_election, daemon=True).start()
    
    def start_election(self):
        if self.in_election:
            return
        self.in_election = True
        self.leader_id = None
        print(f"[ELECTION] Node {self.node_id} starting election...")
        
        higher_nodes = [nid for nid in NODES if nid > self.node_id]
        if not higher_nodes:
            self._become_leader()
            return
        
        # Send ELECTION to higher nodes
        responses = 0
        for nid in higher_nodes:
            if self._send_msg(nid, "ELECTION"):
                responses += 1
        
        if responses == 0:
            # Wait a bit just in case
            time.sleep(1)
            if self.in_election:
                self._become_leader()
        else:
            # Wait for COORDINATOR message
            pass

    def _become_leader(self):
        if not self.in_election:
            return
        self.leader_id = self.node_id
        self.in_election = False
        print(f"[ELECTION] I am the new leader (Node {self.node_id})")
        for nid in NODES:
            if nid != self.node_id:
                self._send_msg(nid, f"COORDINATOR {self.node_id}")
        self.on_leader_change(self.node_id)
        
    def _listen(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(1024)
                msg = data.decode('utf-8')
                if msg == "ELECTION":
                    # Send OK back
                    self.sock.sendto(b"OK", addr)
                    if not self.in_election:
                        threading.Thread(target=self.start_election, daemon=True).start()
                elif msg.startswith("COORDINATOR"):
                    _, leader_id = msg.split()
                    self.leader_id = int(leader_id)
                    self.in_election = False
                    print(f"[ELECTION] New leader elected: Node {self.leader_id}")
                    self.on_leader_change(self.leader_id)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except Exception as e:
                pass

    def _send_msg(self, target_id, msg):
        try:
            target_host, target_base_port = NODES[target_id]
            target_port = target_base_port + ELECTION_PORT_OFFSET
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.settimeout(0.5)
            s.sendto(msg.encode('utf-8'), (target_host, target_port))
            if msg == "ELECTION":
                try:
                    data, _ = s.recvfrom(1024)
                    if data.decode('utf-8') == "OK":
                        return True
                except socket.timeout:
                    return False
            return True
        except:
            return False
