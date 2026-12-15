"""Expose the native simple-send submission helper on a private demo TCP address."""
import argparse
import socketserver
import subprocess


class Ingress(socketserver.StreamRequestHandler):
    def handle(self):
        subprocess.run(self.server.command, stdin=self.request, stdout=self.request, check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("listen", help="host:port")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="native collision-submit command and its mempool socket")
    args = parser.parse_args()
    host, port = args.listen.rsplit(":", 1)
    class Server(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
    with Server((host, int(port)), Ingress) as server:
        server.command = args.command
        print("READY", flush=True)
        server.serve_forever()
