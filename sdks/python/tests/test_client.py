import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from chaski import ChaskiClient


class _MockChaskiHandler(BaseHTTPRequestHandler):
    requests_log: list[tuple[str, str, dict | None]] = []

    def log_message(self, format: str, *args: object) -> None:
        return

    def _handle(self, method: str) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length)) if length else None
        self.__class__.requests_log.append((method, self.path, body))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps({"ok": True, "path": self.path, "method": method}).encode())

    def do_GET(self) -> None:
        self._handle("GET")

    def do_POST(self) -> None:
        self._handle("POST")

    def do_DELETE(self) -> None:
        self._handle("DELETE")


class TestPythonSdkParity(unittest.TestCase):
    def test_v06_methods_route_to_expected_endpoints(self) -> None:
        _MockChaskiHandler.requests_log.clear()
        srv = HTTPServer(("127.0.0.1", 0), _MockChaskiHandler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            client = ChaskiClient(f"http://127.0.0.1:{port}", namespace="acme")
            self.assertEqual(client.upsert_memory("a1", "hello", tags=["vip"])["path"], "/admin/v1/memory")
            self.assertEqual(client.search_memory("hello")["path"], "/admin/v1/memory/search")
            self.assertEqual(client.delete_memory("m1")["path"], "/admin/v1/memory/m1")
            self.assertEqual(
                client.query_stream("orders", group_by="tier")["path"],
                "/v1/namespaces/acme/streams/orders/query",
            )
            self.assertEqual(client.route_semantic("refund")["path"], "/admin/v1/agents/route/semantic")
            self.assertEqual(
                client.create_schedule("ops.ticks", "tick", cron="@every 30s")["path"],
                "/admin/v1/schedules",
            )
            self.assertEqual(client.create_pipe("a", "b")["path"], "/admin/v1/pipes")
            self.assertEqual(client.start_saga("refund", [{"name": "s1", "action": "a"}])["path"], "/admin/v1/sagas")
            self.assertEqual(
                client.complete_saga_step("sg1", "s1")["path"],
                "/admin/v1/sagas/sg1/step/s1/complete",
            )
            self.assertEqual(
                client.fail_saga_step("sg1", "s1", "err")["path"],
                "/admin/v1/sagas/sg1/step/s1/fail",
            )
            self.assertEqual(
                client.complete_saga_compensation("sg1", "s1")["path"],
                "/admin/v1/sagas/sg1/compensate/s1/complete",
            )
            self.assertIn("/admin/v1/traces/otlp", client.export_otlp_traces(correlation_id="c1")["path"])
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
