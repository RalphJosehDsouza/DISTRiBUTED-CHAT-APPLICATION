import socket
import time
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import NODES

def print_dashboard():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(1.0)
    
    while True:
        os.system('cls' if os.name == 'nt' else 'clear')
        print("=== Distributed Chat Node Status ===")
        print(f"{'Node ID':<10} | {'Status':<15} | {'Leader ID':<10}")
        print("-" * 40)
        
        for nid, (host, base_port) in NODES.items():
            port = base_port + 300 # Heartbeat port
            status = "OFFLINE"
            leader = "N/A"
            try:
                sock.sendto(b"STATUS", (host, port))
                data, _ = sock.recvfrom(1024)
                msg = data.decode('utf-8')
                parts = msg.split()
                if len(parts) == 2:
                    status = parts[0]
                    leader = parts[1]
                elif len(parts) == 1:
                    status = parts[0]
            except:
                pass
                
            print(f"{nid:<10} | {status:<15} | {leader:<10}")
            
        print("-" * 40)
        print("Updating every 2 seconds... (Ctrl+C to stop)")
        time.sleep(2)

if __name__ == "__main__":
    print_dashboard()
