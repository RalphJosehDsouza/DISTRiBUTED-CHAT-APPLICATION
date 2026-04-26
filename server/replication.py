import socket
import threading
import json
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import NODES, NODE_ID, REPLICATION_PORT_OFFSET

class Replication:
    def __init__(self, get_leader_id):
        self.get_leader_id = get_leader_id
        self.node_id = NODE_ID
        self.messages = []
        self.running = True
        host, base_port = NODES[self.node_id]
        self.port = base_port + REPLICATION_PORT_OFFSET
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, self.port))
        self.sock.listen(5)
        
    def start(self):
        threading.Thread(target=self._listen, daemon=True).start()
        
    def _listen(self):
        while self.running:
            try:
                conn, addr = self.sock.accept()
                threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()
            except:
                pass
                
    def _handle_conn(self, conn):
        try:
            data = conn.recv(65536).decode('utf-8')
            if data:
                payload = json.loads(data)
                if payload['type'] == 'REPLICATE':
                    msg = payload['message']
                    if msg not in self.messages:
                        self.messages.append(msg)
                elif payload['type'] == 'SYNC':
                    # Send local messages to the new node
                    conn.send(json.dumps({'messages': self.messages}).encode('utf-8'))
        except:
            pass
        finally:
            conn.close()
            
    def replicate(self, msg):
        if msg not in self.messages:
            self.messages.append(msg)
        for nid in NODES:
            if nid != self.node_id:
                try:
                    host, base_port = NODES[nid]
                    port = base_port + REPLICATION_PORT_OFFSET
                    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    s.settimeout(1.0)
                    s.connect((host, port))
                    s.send(json.dumps({'type': 'REPLICATE', 'message': msg}).encode('utf-8'))
                    s.close()
                except:
                    pass

    def sync_from_leader(self, leader_id):
        if leader_id is None:
            return
        try:
            host, base_port = NODES[leader_id]
            port = base_port + REPLICATION_PORT_OFFSET
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(2.0)
            s.connect((host, port))
            s.send(json.dumps({'type': 'SYNC'}).encode('utf-8'))
            data = s.recv(65536).decode('utf-8')
            if data:
                payload = json.loads(data)
                self.messages = payload.get('messages', [])
            s.close()
            print(f"[REPLICATION] Synced {len(self.messages)} messages from leader {leader_id}.")
        except Exception as e:
            print(f"[REPLICATION] Failed to sync from leader: {e}")
