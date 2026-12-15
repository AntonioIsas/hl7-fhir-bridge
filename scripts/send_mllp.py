"""Send HL7 files over MLLP on one connection and print each reply.

Dev tool. It does its own framing, so a bug in the bridge's framing can't hide on both ends.
"""

import argparse
import socket
import sys
from pathlib import Path


def read_reply(conn: socket.socket) -> bytes:
    reply = b""
    while not reply.endswith(b"\x1c\r"):
        chunk = conn.recv(4096)
        if not chunk:
            raise ConnectionError("connection closed before a full reply arrived")
        reply += chunk
    return reply.removeprefix(b"\x0b").removesuffix(b"\x1c\r")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=2575)
    parser.add_argument("--timeout", type=float, default=10.0, help="seconds (default: 10)")
    args = parser.parse_args()

    try:
        with socket.create_connection((args.host, args.port), timeout=args.timeout) as conn:
            for path in args.files:
                message = path.read_bytes().replace(b"\r\n", b"\r").replace(b"\n", b"\r")
                conn.sendall(b"\x0b" + message + b"\x1c\r")
                print(f"--> {path.name}")
                print(read_reply(conn).decode("utf-8", "replace").replace("\r", "\n"))
    except OSError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
