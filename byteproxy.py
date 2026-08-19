"""Byte-counting TCP relay for links whose endpoints we don't instrument
(the Mosquitto bridge). Chain: edge bridge -> byteproxy -> toxiproxy -> cloud."""
import argparse
import socket
import threading

from common import admin_server

totals = {"out": 0, "in": 0}
lock = threading.Lock()


def pump(src, dst, key):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            with lock:
                totals[key] += len(data)
            dst.sendall(data)
    except OSError:
        pass
    finally:
        for s in (src, dst):
            try:
                s.close()
            except OSError:
                pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--listen", type=int, required=True)
    ap.add_argument("--listen-bind", default="127.0.0.1",
                    help="0.0.0.0 in two-host mode so the edge can dial over the LAN")
    ap.add_argument("--upstream", required=True)
    ap.add_argument("--admin", type=int, required=True)
    args = ap.parse_args()

    admin_server(args.admin, lambda req: dict(totals))

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((args.listen_bind, args.listen))
    srv.listen(8)
    host, port = args.upstream.split(":")
    while True:
        conn, _ = srv.accept()
        try:
            up = socket.create_connection((host, int(port)), timeout=3)
        except OSError:
            conn.close()
            continue
        threading.Thread(target=pump, args=(conn, up, "out"), daemon=True).start()
        threading.Thread(target=pump, args=(up, conn, "in"), daemon=True).start()


if __name__ == "__main__":
    main()
