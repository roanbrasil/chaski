#!/usr/bin/env python3
"""Pluggable External MCP Payment Rail Adapter (x402 / AP2 / ACP / Pix).

Runs OUTSIDE the Chaski broker core as an external Streamable HTTP MCP server.
Register it in Chaski via `POST /admin/v1/mcp/servers` so agents invoke
`payment.authorize`, `payment.capture`, `escrow.lock`, and `escrow.release`
through Chaski's ToolSandbox (mandate caps, Auto-HITL, and hash-chained audit).

Stdlib-only reference implementation (no custody of real funds).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

SUPPORTED_RAILS = ("x402-usdc", "google-ap2", "openai-acp", "pix-br")

TOOLS = [
    {
        "name": "payment.authorize",
        "description": "Authorize a payment on an external rail bound to a signed agreement_id and mandate_id.",
        "inputSchema": {
            "type": "object",
            "required": ["rail", "agreement_id", "mandate_id", "amount_usd", "recipient"],
            "properties": {
                "rail": {"type": "string", "enum": list(SUPPORTED_RAILS)},
                "agreement_id": {"type": "string"},
                "mandate_id": {"type": "string"},
                "amount_usd": {"type": "number", "exclusiveMinimum": 0},
                "recipient": {"type": "string"},
            },
        },
    },
    {
        "name": "payment.capture",
        "description": "Capture a previously authorized payment and return a canonical settlement receipt.",
        "inputSchema": {
            "type": "object",
            "required": ["auth_id"],
            "properties": {"auth_id": {"type": "string"}},
        },
    },
    {
        "name": "escrow.lock",
        "description": "Lock funds in conditional escrow bound to a signed agreement_id until delivery proof.",
        "inputSchema": {
            "type": "object",
            "required": ["rail", "agreement_id", "mandate_id", "amount_usd", "recipient"],
            "properties": {
                "rail": {"type": "string", "enum": list(SUPPORTED_RAILS)},
                "agreement_id": {"type": "string"},
                "mandate_id": {"type": "string"},
                "amount_usd": {"type": "number", "exclusiveMinimum": 0},
                "recipient": {"type": "string"},
            },
        },
    },
    {
        "name": "escrow.release",
        "description": "Release locked escrow funds upon presenting a verifiable delivery_proof_sha256.",
        "inputSchema": {
            "type": "object",
            "required": ["escrow_id", "delivery_proof_sha256"],
            "properties": {
                "escrow_id": {"type": "string"},
                "delivery_proof_sha256": {"type": "string", "minLength": 16},
            },
        },
    },
]

STATE: dict[str, dict[str, Any]] = {"auths": {}, "escrows": {}}


def _digest(seed: str) -> str:
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()


def execute_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
    if name == "payment.authorize":
        rail = args.get("rail", "")
        if rail not in SUPPORTED_RAILS:
            raise ValueError(f"unsupported rail '{rail}'")
        agreement_id = str(args["agreement_id"])
        mandate_id = str(args["mandate_id"])
        amount_usd = float(args["amount_usd"])
        recipient = str(args["recipient"])
        auth_id = "auth-" + _digest(f"{rail}:{agreement_id}:{mandate_id}:{time.time_ns()}")[:16]
        rec = {
            "auth_id": auth_id,
            "rail": rail,
            "agreement_id": agreement_id,
            "mandate_id": mandate_id,
            "amount_usd": amount_usd,
            "recipient": recipient,
            "status": "authorized",
        }
        STATE["auths"][auth_id] = rec
        return rec

    if name == "payment.capture":
        auth_id = str(args["auth_id"])
        rec = STATE["auths"].get(auth_id)
        if not rec:
            raise ValueError(f"unknown auth_id '{auth_id}'")
        rec["status"] = "settled"
        rec["tx_hash"] = "0x" + _digest(f"capture:{auth_id}:{rec['agreement_id']}")[:40]
        return rec

    if name == "escrow.lock":
        rail = args.get("rail", "")
        if rail not in SUPPORTED_RAILS:
            raise ValueError(f"unsupported rail '{rail}'")
        agreement_id = str(args["agreement_id"])
        mandate_id = str(args["mandate_id"])
        amount_usd = float(args["amount_usd"])
        recipient = str(args["recipient"])
        escrow_id = "esc-" + _digest(f"escrow:{rail}:{agreement_id}:{time.time_ns()}")[:16]
        rec = {
            "escrow_id": escrow_id,
            "rail": rail,
            "agreement_id": agreement_id,
            "mandate_id": mandate_id,
            "amount_usd": amount_usd,
            "recipient": recipient,
            "status": "locked",
        }
        STATE["escrows"][escrow_id] = rec
        return rec

    if name == "escrow.release":
        escrow_id = str(args["escrow_id"])
        proof = str(args["delivery_proof_sha256"])
        if len(proof) < 16:
            raise ValueError("delivery_proof_sha256 must be at least 16 hex chars")
        rec = STATE["escrows"].get(escrow_id)
        if not rec:
            raise ValueError(f"unknown escrow_id '{escrow_id}'")
        rec["status"] = "released"
        rec["delivery_proof_sha256"] = proof
        rec["tx_hash"] = "0x" + _digest(f"release:{escrow_id}:{proof}")[:40]
        return rec

    raise ValueError(f"unknown tool '{name}'")


class McpRailHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
        req_id = body.get("id")
        method = body.get("method", "")
        params = body.get("params") or {}

        if method == "initialize":
            self._send_json(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2026-07-28",
                        "serverInfo": {"name": "chaski-rail-adapter", "version": "0.1.0"},
                        "capabilities": {"tools": {}},
                    },
                },
            )
            return

        if method == "tools/list":
            self._send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}})
            return

        if method == "tools/call":
            try:
                out = execute_tool(str(params.get("name", "")), params.get("arguments") or {})
                self._send_json(
                    200,
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": json.dumps(out)}],
                            "isError": False,
                        },
                    },
                )
            except Exception as err:
                self._send_json(
                    200,
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": str(err)}],
                            "isError": True,
                        },
                    },
                )
            return

        self._send_json(
            200,
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"method not found: {method}"},
            },
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Chaski External MCP Payment Rail Adapter")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18390)
    args = parser.parse_args()
    server = ThreadingHTTPServer((args.host, args.port), McpRailHandler)
    print(f"MCP Rail Adapter listening on http://{args.host}:{args.port}/mcp", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
