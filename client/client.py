import socket
import threading
import sys
import os
import time

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import NODES

class ChatClient:
    def __init__(self):
        self.sock = None
        self.running = True
        
    def connect_to_leader(self):
        print("Looking for the Leader Node...")
        while self.running:
            for nid, (host, port) in NODES.items():
                try:
                    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    s.settimeout(2.0)
                    s.connect((host, port))
                    # Test if leader
                    s.settimeout(None)
                    msg = s.recv(1024).decode('utf-8')
                    if msg.startswith("NOT_LEADER"):
                        s.close()
                        continue
                        
                    print(f"Connected to Leader Node {nid}!")
                    self.sock = s
                    if msg.startswith("OK\n"):
                        print(msg[3:], end="")
                    return
                except Exception as e:
                    pass
            print("No leader found. Retrying in 3 seconds...")
            time.sleep(3)
            
    def start(self):
        self.connect_to_leader()
        
        threading.Thread(target=self._receive, daemon=True).start()
        
        try:
            while self.running:
                msg = input()
                if self.sock and msg:
                    try:
                        self.sock.send(msg.encode('utf-8'))
                    except:
                        print("Connection lost.")
                        self.sock.close()
                        self.sock = None
                        self.connect_to_leader()
        except KeyboardInterrupt:
            self.running = False
            if self.sock:
                self.sock.close()
            print("\nExiting chat.")
                
    def _receive(self):
        while self.running:
            if self.sock:
                try:
                    data = self.sock.recv(4096).decode('utf-8')
                    if not data:
                        raise Exception("Disconnected")
                    print(data, end="")
                except:
                    if self.running:
                        self.sock = None
                        print("\nLost connection to server. Reconnecting...")
                        self.connect_to_leader()
            else:
                time.sleep(1)

if __name__ == "__main__":
    client = ChatClient()
    client.start()
