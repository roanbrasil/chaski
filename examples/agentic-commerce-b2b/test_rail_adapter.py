#!/usr/bin/env python3
"""Unit tests for the pluggable external MCP payment rail adapter."""

from __future__ import annotations

import importlib.util
import pathlib
import unittest

ADAPTER_PATH = pathlib.Path(__file__).resolve().parent / "rails" / "mcp_rail_adapter.py"
SPEC = importlib.util.spec_from_file_location("mcp_rail_adapter", ADAPTER_PATH)
assert SPEC and SPEC.loader
adapter = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(adapter)


class TestMcpRailAdapter(unittest.TestCase):
    def setUp(self) -> None:
        adapter.STATE["auths"].clear()
        adapter.STATE["escrows"].clear()

    def test_authorize_and_capture_across_all_supported_rails(self) -> None:
        for rail in ("x402-usdc", "google-ap2", "openai-acp", "pix-br"):
            auth = adapter.execute_tool(
                "payment.authorize",
                {
                    "rail": rail,
                    "agreement_id": f"agr-{rail}",
                    "mandate_id": "mnd-001",
                    "amount_usd": 125.50,
                    "recipient": "agent:seller-cloud-b",
                },
            )
            self.assertEqual(auth["status"], "authorized")
            self.assertEqual(auth["rail"], rail)

            cap = adapter.execute_tool("payment.capture", {"auth_id": auth["auth_id"]})
            self.assertEqual(cap["status"], "settled")
            self.assertTrue(cap["tx_hash"].startswith("0x"))

    def test_escrow_lock_and_conditional_release(self) -> None:
        locked = adapter.execute_tool(
            "escrow.lock",
            {
                "rail": "x402-usdc",
                "agreement_id": "agr-escrow-1",
                "mandate_id": "mnd-001",
                "amount_usd": 215.0,
                "recipient": "agent:seller-cloud-b",
            },
        )
        self.assertEqual(locked["status"], "locked")

        # Short/invalid delivery proof must be rejected
        with self.assertRaises(ValueError):
            adapter.execute_tool(
                "escrow.release",
                {"escrow_id": locked["escrow_id"], "delivery_proof_sha256": "short"},
            )

        released = adapter.execute_tool(
            "escrow.release",
            {
                "escrow_id": locked["escrow_id"],
                "delivery_proof_sha256": "a1b2c3d4e5f60718293a4b5c6d7e8f90",
            },
        )
        self.assertEqual(released["status"], "released")
        self.assertTrue(released["tx_hash"].startswith("0x"))

    def test_rejects_unsupported_rail_and_unknown_ids(self) -> None:
        with self.assertRaises(ValueError):
            adapter.execute_tool(
                "payment.authorize",
                {
                    "rail": "unknown-rail",
                    "agreement_id": "agr-1",
                    "mandate_id": "mnd-1",
                    "amount_usd": 10.0,
                    "recipient": "agent:seller",
                },
            )
        with self.assertRaises(ValueError):
            adapter.execute_tool("payment.capture", {"auth_id": "auth-missing"})


if __name__ == "__main__":
    unittest.main()
