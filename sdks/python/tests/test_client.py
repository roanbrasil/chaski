import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

from chaski import ChaskiClient, ChaskiError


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
            self.assertEqual(client.create_window("raw", "batch")["path"], "/admin/v1/windows")
            self.assertEqual(client.list_windows()["path"], "/admin/v1/windows")
            self.assertEqual(client.delete_window("w1")["path"], "/admin/v1/windows/w1")
            self.assertEqual(client.create_gather("out", ["a", "b"])["path"], "/admin/v1/gathers")
            self.assertEqual(client.list_gathers()["path"], "/admin/v1/gathers")
            self.assertEqual(client.get_gather("g1")["path"], "/admin/v1/gathers/g1")
            self.assertEqual(
                client.contribute_gather("g1", "a", {"ok": True})["path"],
                "/admin/v1/gathers/g1/contribute",
            )
            self.assertEqual(
                client.compile_context(stream="orders", max_tokens=512)["path"],
                "/admin/v1/context/compile",
            )
            self.assertEqual(
                client.register_reflection_policy("orders", "orders.repair")["path"],
                "/admin/v1/reflection/policies",
            )
            self.assertEqual(client.list_reflection_policies()["path"], "/admin/v1/reflection/policies")
            self.assertEqual(
                client.delete_reflection_policy("orders")["path"],
                "/admin/v1/reflection/policies/acme/orders",
            )
            self.assertEqual(
                client.eval_compare("base", "cand", min_pass_rate=0.95)["path"],
                "/admin/v1/evals/compare",
            )
            self.assertIn("/admin/v1/evals/history", client.eval_history()["path"])
            self.assertEqual(client.upsert_budget("t1", max_usd=5.0)["path"], "/admin/v1/budgets")
            self.assertEqual(client.list_budgets()["path"], "/admin/v1/budgets")
            self.assertEqual(client.get_budget("t1")["path"], "/admin/v1/budgets/t1")
            self.assertEqual(
                client.reserve_budget("t1", reservation_id="r1", estimated_usd=0.5)["path"],
                "/admin/v1/budgets/t1/reserve",
            )
            self.assertEqual(
                client.settle_budget("t1", "r1", actual_usd=0.2)["path"],
                "/admin/v1/budgets/t1/settle",
            )
            self.assertEqual(
                client.release_budget("t1", "r1")["path"],
                "/admin/v1/budgets/t1/release",
            )
            self.assertEqual(
                client.outbox_flush("orders", [{"id": "o1", "payload": {}}])["path"],
                "/v1/namespaces/acme/streams/orders/outbox/flush",
            )
            self.assertEqual(
                client.inbox_claim("workers", "e1", source="svc")["path"],
                "/admin/v1/inbox/workers/claim",
            )
            self.assertEqual(client.inbox_stats("workers")["path"], "/admin/v1/inbox/workers/stats")
            self.assertEqual(
                client.agent_circuit_status("a1")["path"], "/admin/v1/agents/acme/a1/circuit"
            )
            self.assertEqual(
                client.agent_record_failure("a1", threshold=2)["path"],
                "/admin/v1/agents/acme/a1/health/failure",
            )
            self.assertEqual(
                client.agent_record_success("a1")["path"],
                "/admin/v1/agents/acme/a1/health/success",
            )
            self.assertEqual(
                client.agent_reset_circuit("a1")["path"],
                "/admin/v1/agents/acme/a1/circuit/reset",
            )
            self.assertEqual(
                client.create_webhook("orders", "https://example.com/hook")["path"],
                "/admin/v1/webhooks",
            )
            self.assertEqual(client.list_webhooks()["path"], "/admin/v1/webhooks")
            self.assertEqual(client.delete_webhook("wh-1")["path"], "/admin/v1/webhooks/wh-1")
            self.assertIn("/admin/v1/streams/acme/orders/snapshot", client.export_snapshot("orders"))
            self.assertEqual(
                client.restore_snapshot("orders", '{"id":"1","payload":{}}\n')["path"],
                "/admin/v1/streams/acme/orders/restore",
            )
            self.assertEqual(
                client.set_canary_policy("triage", {"1.0.0": 80, "2.0.0": 20})["path"],
                "/admin/v1/agents/canary",
            )
            self.assertEqual(client.list_canary_policies()["path"], "/admin/v1/agents/canary")
            self.assertEqual(
                client.delete_canary_policy("triage")["path"],
                "/admin/v1/agents/canary/acme/triage",
            )
        finally:
            srv.shutdown()
            srv.server_close()

    def test_actions_and_forks_send_what_the_server_expects(self) -> None:
        _MockChaskiHandler.requests_log.clear()
        srv = HTTPServer(("127.0.0.1", 0), _MockChaskiHandler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        client = ChaskiClient(f"http://127.0.0.1:{srv.server_address[1]}")
        client.begin_action("refund/1", "payments.refund", {"order": 1})
        client.finish_action("refund/1", "t", happened=True, result={"id": 9})
        client.vote_action("refund/1", approve=True)
        client.resolve_action("refund/1", happened=False)
        client.fork_stream("orders", "try-1", ttl_seconds=60)
        client.promote_fork("try-1")
        srv.shutdown()
        srv.server_close()
        paths = [path for _, path, _ in _MockChaskiHandler.requests_log]
        self.assertEqual(
            paths,
            [
                "/admin/v1/actions/default",
                "/admin/v1/actions/default/refund%2F1/finish",
                "/admin/v1/actions/default/refund%2F1/vote",
                "/admin/v1/actions/default/refund%2F1/resolve",
                "/admin/v1/streams/default/orders/forks",
                "/admin/v1/streams/default/try-1/promote",
            ],
        )


class _PagedHandler(BaseHTTPRequestHandler):
    pages: dict[str | None, dict] = {}
    queries: list[dict[str, list[str]]] = []

    def log_message(self, format: str, *args: object) -> None:
        return

    def do_GET(self) -> None:
        query = parse_qs(urlsplit(self.path).query)
        self.queries.append(query)
        body = json.dumps(self.pages[query.get("cursor", [None])[0]]).encode()
        self.send_response(200)
        self.end_headers()
        self.wfile.write(body)


class TestEventPages(unittest.TestCase):
    def setUp(self) -> None:
        srv = HTTPServer(("127.0.0.1", 0), _PagedHandler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        _PagedHandler.queries.clear()
        self.client = ChaskiClient(f"http://127.0.0.1:{srv.server_address[1]}")

    def test_iter_events_follows_the_cursor_past_an_empty_page(self) -> None:
        _PagedHandler.pages = {
            None: {"events": [{"id": "a"}], "next_cursor": "0:2,1:1", "has_more": True},
            "0:2,1:1": {"events": [], "next_cursor": "0:9,1:1", "has_more": True},
            "0:9,1:1": {"events": [{"id": "b"}], "next_cursor": "0:9,1:2", "has_more": False},
        }
        events = list(self.client.iter_events("orders", page_size=1))
        self.assertEqual([e["id"] for e in events], ["a", "b"])
        self.assertEqual([q["limit"] for q in _PagedHandler.queries], [["1"]] * 3)

    def test_an_older_broker_is_refused(self) -> None:
        _PagedHandler.pages = {None: {"events": [{"id": "a"}]}}
        with self.assertRaisesRegex(RuntimeError, "too old"):
            list(self.client.iter_events("orders"))


class _FailingHandler(_MockChaskiHandler):
    requests_log: list[tuple[str, str, dict | None]] = []

    def _handle(self, method: str) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.requests_log.append((method, self.path, body))
        # The first answer is lost on the way, the second one is an error.
        if len(self.requests_log) == 1:
            self.close_connection = True
            return
        self.send_error(503)


class TestEventIds(unittest.TestCase):
    def test_a_failed_publication_names_the_id_for_the_next_attempt(self) -> None:
        srv = HTTPServer(("127.0.0.1", 0), _FailingHandler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        client = ChaskiClient(f"http://127.0.0.1:{srv.server_address[1]}")
        with self.assertRaises(OSError) as lost:
            client.publish("orders", "order.created", {})
        with self.assertRaises(ChaskiError) as refused:
            client.publish("orders", "order.created", {}, event_id=lost.exception.event_id)
        with self.assertRaises(ChaskiError) as other:
            client.publish("orders", "order.created", {})
        sent = [body["id"] for _, _, body in _FailingHandler.requests_log]
        self.assertTrue(sent[0])
        self.assertEqual(sent[:2], [refused.exception.event_id] * 2)
        self.assertEqual(sent[2], other.exception.event_id)
        self.assertNotEqual(sent[0], sent[2])


class _Member(HTTPServer):
    """Answers each call with the next status of ``answers``; the last one stays."""

    def __init__(self, *answers: int, leader: str = "") -> None:
        super().__init__(("127.0.0.1", 0), _MemberHandler)
        self.answers = list(answers)
        self.leader = leader
        self.calls: list[tuple[str, str]] = []
        self.url = f"http://127.0.0.1:{self.server_address[1]}"
        threading.Thread(target=self.serve_forever, daemon=True).start()


class _MemberHandler(BaseHTTPRequestHandler):
    server: _Member

    def _handle(self) -> None:
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.server.calls.append((self.command, json.loads(raw).get("id", "") if raw else ""))
        answers = self.server.answers
        status = answers.pop(0) if len(answers) > 1 else answers[0]
        self.send_response(status)
        if status == 503 and self.server.leader:
            self.send_header("chaski-leader", self.server.leader)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    do_GET = do_POST = _handle

    def log_message(self, *args: object) -> None:
        pass


class TestFailover(unittest.TestCase):
    def member(self, *answers: int, leader: str = "") -> _Member:
        member = _Member(*answers, leader=leader)
        self.addCleanup(member.server_close)
        self.addCleanup(member.shutdown)
        return member

    def gone(self) -> str:
        member = _Member(200)
        member.shutdown()
        member.server_close()
        return member.url

    def test_a_publication_goes_to_the_leader_that_a_member_names(self) -> None:
        leader, other = self.member(202), self.member(503)
        first = self.member(503, leader=leader.url + "/")
        client = ChaskiClient([first.url, other.url, leader.url])
        client.publish("orders", "order.created", {}, event_id="e1")
        client.publish("orders", "order.created", {}, event_id="e2")
        self.assertEqual(first.calls, [("POST", "e1")])
        self.assertEqual(other.calls, [])
        self.assertEqual(leader.calls, [("POST", "e1"), ("POST", "e2")])

    def test_a_publication_waits_for_a_new_leader_and_keeps_its_id(self) -> None:
        member = self.member(503, 503, 202)
        client = ChaskiClient([self.gone(), member.url])
        client.publish("orders", "order.created", {})
        sent = {event_id for _, event_id in member.calls}
        self.assertEqual((len(member.calls), len(sent)), (3, 1))

    def test_the_attempts_have_a_limit(self) -> None:
        member = self.member(503)
        client = ChaskiClient([member.url, self.gone()], retry_seconds=0.5)
        with self.assertRaises((ChaskiError, OSError)) as failed:
            client.publish("orders", "order.created", {}, event_id="e1")
        self.assertEqual(failed.exception.event_id, "e1")
        self.assertTrue(1 < len(member.calls) < 20, member.calls)

    def test_other_changes_are_not_sent_twice(self) -> None:
        leader = self.member(200)
        first = self.member(503, leader=leader.url)
        client = ChaskiClient([self.gone(), first.url, leader.url])
        # The first address was never reached, so the call goes on to the second one.
        with self.assertRaises(ChaskiError):
            client.create_stream("orders")
        self.assertEqual((len(first.calls), len(leader.calls)), (1, 0))
        # The next call goes to the leader.
        client.create_stream("orders")
        self.assertEqual((len(first.calls), len(leader.calls)), (1, 1))

    def test_the_key_goes_only_to_the_listed_addresses(self) -> None:
        stranger, second = self.member(202), self.member(202)
        first = self.member(503, leader=stranger.url)
        client = ChaskiClient([first.url, second.url], api_key="secret")
        client.publish("orders", "order.created", {})
        self.assertEqual((len(stranger.calls), len(second.calls)), (0, 1))

    def test_one_address_fails_at_once_as_before(self) -> None:
        member = self.member(503)
        with self.assertRaises(ChaskiError):
            ChaskiClient(member.url).publish("orders", "order.created", {})
        self.assertEqual(len(member.calls), 1)
        with self.assertRaises(ValueError):
            ChaskiClient([])


if __name__ == "__main__":
    unittest.main()
