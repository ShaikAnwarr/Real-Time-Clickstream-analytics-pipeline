# generator/click_generator.py
import socket
import json
import random
import time
import uuid
from datetime import datetime
import argparse

EVENT_TYPES = ["page_view", "add_to_cart", "purchase", "search"]
PAGES = ["home", "category", "product", "cart", "checkout"]
PRODUCT_IDS = [f"prod_{i:03d}" for i in range(1, 51)]
USERS = [f"user_{i:04d}" for i in range(1, 501)]

def gen_event():
    user_id = random.choice(USERS)
    session_id = str(uuid.uuid4())
    event_type = random.choices(EVENT_TYPES, weights=[0.7, 0.15, 0.05, 0.1])[0]
    page = random.choice(PAGES)
    product_id = random.choice(PRODUCT_IDS) if page == "product" or event_type in ("add_to_cart", "purchase") else None
    price = round(random.uniform(5.0, 500.0), 2) if product_id else None
    timestamp = datetime.utcnow().isoformat() + "Z"

    return {
        "user_id": user_id,
        "session_id": session_id,
        "event_type": event_type,
        "page": page,
        "product_id": product_id,
        "price": price,
        "timestamp": timestamp
    }

def stream_events(host, port, rate=10, burst=1):
    """
    Connect to a TCP socket and send events continuously.
    rate: average events per second
    burst: number of events per send
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        print(f"[generator] Connecting to {host}:{port} ...")
        connected = False
        while not connected:
            try:
                s.connect((host, port))
                connected = True
            except Exception as e:
                print(f"[generator] Socket connect failed, retrying in 2s: {e}")
                time.sleep(2)

        print("[generator] Connected. Streaming events...")
        try:
            while True:
                for _ in range(burst):
                    ev = gen_event()
                    line = json.dumps(ev) + "\n"
                    s.sendall(line.encode("utf-8"))
                # vary sleep to simulate burstiness
                sleep_time = max(0.01, random.expovariate(rate))
                time.sleep(sleep_time)
        except BrokenPipeError:
            print("[generator] Connection closed by peer.")
        except KeyboardInterrupt:
            print("[generator] Stopped by user.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Clickstream event generator (TCP socket).")
    parser.add_argument("--host", default="localhost", help="Socket host to connect to (Spark server)")
    parser.add_argument("--port", type=int, default=9999, help="Socket port to connect to")
    parser.add_argument("--rate", type=float, default=5.0, help="Average events per second")
    parser.add_argument("--burst", type=int, default=1, help="Events sent per write")
    args = parser.parse_args()
    stream_events(args.host, args.port, rate=args.rate, burst=args.burst)
