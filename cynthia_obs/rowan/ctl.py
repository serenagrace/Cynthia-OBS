"""Inspect or manually restart the independent Cynthia Rowan's bot."""

import argparse
import json
import socket


def main():
    """Query Rowan state or permit a deliberately stopped bot to start."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("status", "start"))
    parser.add_argument("--socket", default="/run/cynthia-rowan/rowan.sock")
    args = parser.parse_args()
    request = {"type": "status"} if args.command == "status" else {"type": "start"}
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(3)
        client.connect(args.socket)
        client.sendall(json.dumps(request).encode() + b"\n")
        with client.makefile("rb") as response:
            result = json.loads(response.readline(65537))
    if not result.get("ok"):
        raise SystemExit("Rowan rejected the request.")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
