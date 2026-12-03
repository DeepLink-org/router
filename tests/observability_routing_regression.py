"""Exercise session routing with observation off/on using real CPU router processes."""

import argparse
import json
import os
import socket
import subprocess
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def run(binary, output):
    output.mkdir(parents=True)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    captured = []
    servers = []
    for index in range(2):

        class Worker(BaseHTTPRequestHandler):
            identity = index

            def log_message(self, *args):
                pass

            def reply(self, data):
                raw = json.dumps(data).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                self.reply(
                    {"data": [{"id": "fixture"}], "model_path": "fixture", "dp_size": 1}
                )

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                captured.append(
                    {
                        "worker": self.identity,
                        "body": body,
                        "request_id": self.headers.get("X-Request-Id"),
                    }
                )
                self.reply({"choices": [{"message": {"content": str(self.identity)}}]})

        server = ThreadingHTTPServer(("127.0.0.1", 0), Worker)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
    results = []
    try:
        for observed in (False, True):
            port, metrics = free_port(), free_port()
            env = dict(
                os.environ,
                NO_PROXY="127.0.0.1,localhost",
                no_proxy="127.0.0.1,localhost",
                OBSERVABILITY_ENABLED="1" if observed else "0",
                OBSERVABILITY_LOG_DIR=str(output / "observations"),
            )
            # Do not send alerts or export traces during this local regression.
            for key in (
                "OBSERVABILITY_ALERT_CONFIG",
                "OBSERVABILITY_WEBHOOK_URL_FILE",
                "OTEL_EXPORTER_OTLP_ENDPOINT",
            ):
                env.pop(key, None)
            command = [
                str(binary),
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--prometheus-port",
                str(metrics),
                "--backend",
                "vllm",
                "--policy",
                "sticky_least_loaded",
                "--disable-retries",
                "--disable-circuit-breaker",
                "--worker-startup-check-interval",
                "1",
                "--worker-urls",
                *[f"http://127.0.0.1:{s.server_port}" for s in servers],
            ]
            with (output / f"router-observation-{observed}.log").open("wb") as log:
                process = subprocess.Popen(
                    command, env=env, stdout=log, stderr=subprocess.STDOUT
                )
                try:
                    deadline = time.monotonic() + 45
                    while time.monotonic() < deadline:
                        assert process.poll() is None, "router exited during startup"
                        try:
                            with opener.open(
                                f"http://127.0.0.1:{port}/readiness", timeout=1
                            ):
                                break
                        except OSError:
                            time.sleep(0.05)
                    else:
                        raise AssertionError("readiness timeout")
                    offset = len(captured)
                    for user in ["session-a"] * 4 + ["session-b"] * 2:
                        body = {
                            "model": "fixture",
                            "user": user,
                            "messages": [
                                {"role": "user", "content": f"turn {len(captured)}"}
                            ],
                        }
                        request = urllib.request.Request(
                            f"http://127.0.0.1:{port}/v1/chat/completions",
                            data=json.dumps(body).encode(),
                            headers={"Content-Type": "application/json"},
                        )
                        with opener.open(request, timeout=10) as response:
                            assert response.status == 200
                            response.read()
                    rows = captured[offset:]
                    first = {row["worker"] for row in rows[:4]}
                    second = {row["worker"] for row in rows[4:]}
                    assert len(first) == len(second) == 1, (observed, rows)
                    assert first != second, (observed, rows)
                    if observed:
                        assert all(row["request_id"] for row in rows), rows
                    results.append(
                        {
                            "observation": observed,
                            "requests": len(rows),
                            "body_sessions_preserved": True,
                            "new_sessions_balanced": True,
                        }
                    )
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=10)
        (output / "summary.json").write_text(json.dumps(results, indent=2) + "\n")
        print(json.dumps(results))
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    run(args.binary.resolve(), args.output.resolve())
