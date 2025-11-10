#!/usr/bin/env python3
# simple TCP server that sends newline-delimited JSON events for Spark socket source
import socket, time, json, sys

HOST = "0.0.0.0"
PORT = 9999

sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
sock.bind((HOST, PORT))
sock.listen(1)
print(f"Listening on {HOST}:{PORT} - waiting for connection...")

conn, addr = sock.accept()
print("Client connected from", addr)
i = 0
try:
    while True:
        event = {
            "user_id": f"user{i%5}",
            "session_id": f"ses{i%3}",
            "event_type": "page_view" if i%7 else "purchase",
            "page": "home",
            "product_id": f"prod{ (i%10) }",
            "price": round(10.0 + (i%5)*2.5,2),
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
        }
        line = json.dumps(event) + "\n"
        conn.sendall(line.encode())
        i += 1
        time.sleep(1)
except BrokenPipeError:
    print("Connection closed by client")
finally:
    conn.close()
    sock.close()
