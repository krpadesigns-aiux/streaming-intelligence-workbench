"""Loopback evidence API and explicitly authorized local replay operations."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import time
from urllib.parse import urlsplit

from investigation import InvestigationError, checked_request, configured_provider, investigation, pinned_capture
from sandbox import Sandbox, SandboxError
from storage import REPLAY_PATH, ROOT, read_json, read_snapshot


class EvidenceHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def json_response(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlsplit(self.path).path
        try:
            if path.startswith("/api/sandbox/proposals/"):
                proposal_id = path.rsplit("/", 1)[-1]
                self.json_response(200, self.server.sandbox.get(proposal_id))
                return
            if path == "/health":
                self.json_response(200, {"status": "ok"})
                return
            if path == "/api/investigation/provider":
                provider = configured_provider()
                self.json_response(200, {"mode": "model" if provider else "deterministic",
                                         "model": provider.model if provider else None})
                return
            if path == "/api/replays":
                self.json_response(200, {"replays": [read_json(ROOT / REPLAY_PATH)]})
                return
            if path == "/api/events":
                self.stream()
                return
            if path not in {"/api/snapshot", "/api/pipelines", "/api/incidents", "/api/evidence"} and not path.startswith("/api/evidence/"):
                self.json_response(404, {"error": "unknown_route"})
                return
            snapshot = read_snapshot()
            if snapshot is None:
                self.json_response(404, {"error": "no_streaming_capture"})
                return
            if path == "/api/pipelines":
                payload = {"run_id": snapshot["run_id"], "pipelines": snapshot["pipelines"],
                           "status": snapshot["status"], "as_of": snapshot["provenance"]["captured_at"]}
            elif path == "/api/incidents":
                incidents = snapshot["reconciliation"]["incidents"]
                payload = {"run_id": snapshot["run_id"], "incidents": incidents,
                           "ai_hypotheses": snapshot["ai_hypotheses"]}
            elif path.startswith("/api/evidence/") and path != f"/api/evidence/{snapshot['run_id']}":
                self.json_response(404, {"error": "unknown_run"})
                return
            else:
                payload = snapshot
            self.json_response(200, payload)
        except SandboxError as error:
            self.json_response(error.status, {"error": error.code})
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except (OSError, ValueError):
            self.json_response(503, {"error": "evidence_unavailable_or_invalid"})

    def do_POST(self):
        path = urlsplit(self.path).path
        if path.startswith("/api/sandbox/"):
            self.sandbox_post(path)
            return
        if path != "/api/investigation":
            self.json_response(404, {"error": "unknown_route"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 16384 or self.headers.get_content_type() != "application/json":
                raise InvestigationError("invalid_request", 400)
            payload = checked_request(json.loads(self.rfile.read(length)))
            provider = configured_provider()
            if provider is None:
                raise InvestigationError("provider_not_configured", 503)
            pinned_capture(payload)
        except InvestigationError as error:
            self.json_response(error.status, {"error": error.code})
            return
        except (ValueError, OSError):
            self.json_response(400, {"error": "invalid_request_or_capture"})
            return

        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True

        def emit(frame):
            self.wfile.write((json.dumps(frame) + "\n").encode())
            self.wfile.flush()

        try:
            result = investigation(payload, provider, lambda phase: emit({"phase": phase}))
            emit({"phase": "complete", "result": result})
        except (BrokenPipeError, ConnectionResetError):
            return
        except InvestigationError as error:
            try:
                emit({"phase": "error", "error": error.code})
            except (BrokenPipeError, ConnectionResetError):
                return
        except (ValueError, OSError, KeyError):
            try:
                emit({"phase": "error", "error": "evidence_unavailable"})
            except (BrokenPipeError, ConnectionResetError):
                return

    def sandbox_post(self, path):
        # The model API cannot mint this intent or invoke this endpoint. Keep browser writes same-origin.
        if (self.headers.get("X-Workbench-Intent") != "operator-sandbox"
                or self.headers.get("Origin") not in {"http://127.0.0.1:5173", "http://localhost:5173"}):
            self.close_connection = True
            self.json_response(403, {"error": "operator_intent_required"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 8192 or self.headers.get_content_type() != "application/json":
                raise SandboxError("invalid_request", 400)
            args = json.loads(self.rfile.read(length))
            if not isinstance(args, dict):
                raise SandboxError("invalid_request", 400)
            sandbox = self.server.sandbox
            if path == "/api/sandbox/proposals":
                if set(args) != {"run_id", "revision"} or not isinstance(args["run_id"], str) or type(args["revision"]) is not int:
                    raise SandboxError("invalid_request", 400)
                self.json_response(201, sandbox.propose(args["run_id"], args["revision"]))
                return
            parts = path.strip("/").split("/")
            if len(parts) != 5 or parts[2] != "proposals":
                raise SandboxError("unknown_route", 404)
            _, _, _, proposal_id, action = parts
            allowed = {
                "review": ({"binding"}, lambda: sandbox.review(proposal_id, args["binding"])),
                "authorize": ({"binding", "challenge", "confirmed"}, lambda: sandbox.authorize(
                    proposal_id, args["binding"], args["challenge"], args["confirmed"])),
                "execute": ({"binding", "authorization", "key"}, lambda: sandbox.execute(
                    proposal_id, args["binding"], args["authorization"], args["key"])),
                "stop": (set(), lambda: sandbox.stop(proposal_id)),
                "reconcile": (set(), lambda: sandbox.reconcile(proposal_id)),
            }
            if action not in allowed:
                raise SandboxError("unknown_route", 404)
            keys, operation = allowed[action]
            if set(args) != keys:
                raise SandboxError("invalid_request", 400)
            self.json_response(202 if action == "execute" else 200, operation())
        except SandboxError as error:
            self.close_connection = True
            self.json_response(error.status, {"error": error.code})
        except (ValueError, OSError):
            self.close_connection = True
            self.json_response(400, {"error": "invalid_request_or_capture"})

    def stream(self):
        # Validate before sending headers so malformed evidence can return 503.
        snapshot = read_snapshot()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        last_id = self.headers.get("Last-Event-ID")
        last_write = time.monotonic()
        try:
            while True:
                if snapshot:
                    event_id = f"{snapshot['run_id']}:{snapshot['revision']}"
                    if event_id != last_id:
                        frame = f"id: {event_id}\nevent: snapshot\ndata: {json.dumps(snapshot)}\n\n"
                        self.wfile.write(frame.encode())
                        self.wfile.flush()
                        last_id = event_id
                        last_write = time.monotonic()
                if time.monotonic() - last_write >= 10:
                    self.wfile.write(b": heartbeat\n\n")
                    self.wfile.flush()
                    last_write = time.monotonic()
                time.sleep(0.5)
                snapshot = read_snapshot()
        except (OSError, ValueError):
            # Headers are already committed. Reconnects revalidate the latest snapshot.
            return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", default=8765, type=int)
    args = parser.parse_args()
    with ThreadingHTTPServer(("127.0.0.1", args.port), EvidenceHandler) as server:
        server.sandbox = Sandbox()
        print(f"Evidence API listening at http://127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
