# generator/send_clicks.py
import socket, time, json, random
HOST = "localhost"   # should match SOCKET_HOST in streaming_app.py
PORT = 9999          # should match SOCKET_PORT

pages = ["home","search","product","cart","checkout"]
event_types = ["page_view","add_to_cart","purchase","search"]

def random_event():
    return {
        "user_id": f"user_{random.randint(1,200)}",
        "session_id": f"ses_{random.randint(1,1000)}",
        "event_type": random.choice(event_types),
        "page": random.choice(pages),
        "product_id": f"prod_{random.randint(1,50)}",
        "price": round(random.uniform(5,500),2),
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
    }

def run():
    with socket.create_connection((HOST, PORT)) as sock:
        print("Connected to", HOST, PORT)
        while True:
            ev = random_event()
            line = json.dumps(ev) + "\n"
            sock.sendall(line.encode("utf-8"))
            print("sent:", line.strip())
            time.sleep(0.5)   # adjust rate

if __name__ == "__main__":
    try:
        run()
    except Exception as e:
        print("error:", e)
