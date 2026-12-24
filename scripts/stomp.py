#!/usr/bin/env python3
"""A STOMP client over WebSocket, standard library only.

Usage: stomp.py SERVICE PORT TOKEN SECONDS

Subscribes to one service's destinations, sends one message to each STOMP handler (all carrying TOKEN), then prints
every message it receives as "destination body" for SECONDS seconds. "ready" is printed once it has subscribed.
"""
import base64, json, os, socket, struct, sys, time

HOST = os.environ.get("APP_HOST", "localhost")
PORT = 0


def send_frame(sock, data: bytes):
    mask = os.urandom(4)
    head = bytes([0x81])
    head += bytes([0x80 | len(data)]) if len(data) < 126 else bytes([0x80 | 126]) + struct.pack(">H", len(data))
    sock.sendall(head + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))


def stomp(sock, command, headers, body=""):
    lines = [command] + [f"{k}:{v}" for k, v in headers.items()]
    send_frame(sock, ("\n".join(lines) + "\n\n" + body + "\0").encode())


def read_exactly(stream, n):
    data = stream.read(n)
    if data is None or len(data) < n:
        raise ConnectionError("connection closed")
    return data


def read_message(stream):
    """One WebSocket message, reassembled from its fragments."""
    payload = b""
    while True:
        first, second = read_exactly(stream, 2)
        length = second & 0x7F
        if length == 126:
            length = struct.unpack(">H", read_exactly(stream, 2))[0]
        elif length == 127:
            length = struct.unpack(">Q", read_exactly(stream, 8))[0]
        data = read_exactly(stream, length)
        if first & 0x0F == 0x8:
            raise ConnectionError("server closed the connection")
        payload += data
        if first & 0x80:
            return payload.decode()


def main():
    global PORT
    service, PORT = sys.argv[1], int(sys.argv[2])
    token, seconds = sys.argv[3], float(sys.argv[4])
    sock = socket.create_connection((HOST, PORT), timeout=10)
    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall((f"GET /ws HTTP/1.1\r\nHost: {HOST}:{PORT}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
                  f"Sec-WebSocket-Protocol: v12.stomp\r\n\r\n").encode())
    stream = sock.makefile("rb")
    status = stream.readline()
    if b"101" not in status:
        sys.exit(f"WebSocket handshake failed: {status!r}")
    while stream.readline() not in (b"\r\n", b""):
        pass

    stomp(sock, "CONNECT", {"accept-version": "1.2", "host": HOST, "heart-beat": "0,0"})
    if not read_message(stream).startswith("CONNECTED"):
        sys.exit("STOMP CONNECT refused")

    destinations = [f"/topic/{service}/{name}" for name in
                    ["shipments", "shipments.status", "messages", "echo-messages", "notifications-3"]]
    destinations.append(f"/user/queue/{service}/private-messages")
    for i, destination in enumerate(destinations):
        stomp(sock, "SUBSCRIBE", {"id": str(i), "destination": destination})
    time.sleep(1)

    stomp(sock, "SUBSCRIBE", {"id": "n3", "destination": f"/app/{service}/notifications-3"})
    for name in ["status", "redirect"]:
        body = json.dumps({"orderId": f"stomp-{name}-{token}", "address": "1 Demo Street"})
        stomp(sock, "SEND", {"destination": f"/app/{service}/shipments.{name}",
                             "content-type": "application/json"}, body)
    for name in ["messages", "echo-messages", "private-messages"]:
        stomp(sock, "SEND", {"destination": f"/app/{service}/{name}", "content-type": "text/plain"},
              f"stomp-{name}-{token}")
    print("ready", flush=True)

    deadline = time.monotonic() + seconds
    sock.settimeout(None)
    while time.monotonic() < deadline:
        sock.settimeout(max(0.1, deadline - time.monotonic()))
        try:
            frame = read_message(stream)
        except (socket.timeout, TimeoutError, ConnectionError):
            break
        if frame.startswith("MESSAGE"):
            head, _, body = frame.partition("\n\n")
            headers = dict(line.split(":", 1) for line in head.split("\n")[1:])
            print(headers["destination"], body.rstrip("\0\n").replace("\n", " "), flush=True)


if __name__ == "__main__":
    main()
