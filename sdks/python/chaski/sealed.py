"""Optional, client-side agent envelopes. Install chaski-sdk[sealed]."""

from __future__ import annotations

import base64
import json
import os
import re
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


def _encode(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _aad(stream_id: str, event_id: str, version: int) -> bytes:
    if type(version) is not int or version < 1 or version > 2**32 - 1:
        raise ValueError("invalid key version")
    return f"chaski.sealed.v1\n{UUID(stream_id)}\n{UUID(event_id)}\n{version}".encode(
        "ascii"
    )


@dataclass(frozen=True)
class Recipient:
    """A versioned public key. Refresh it on key rotation."""

    version: int
    public_key: rsa.RSAPublicKey

    def seal(self, stream_id: str, agent_event: dict[str, Any]) -> dict[str, Any]:
        """Return an opaque publish body. Reuse the exact body on retry."""
        if self.public_key.key_size not in (2048, 3072, 4096):
            raise ValueError("unsupported RSA key size")
        message_id = str(uuid4())
        aad = _aad(stream_id, message_id, self.version)
        key = AESGCM.generate_key(bit_length=256)
        nonce = os.urandom(12)
        ciphertext = AESGCM(key).encrypt(
            nonce, json.dumps(agent_event, allow_nan=False).encode(), aad
        )
        wrapped = self.public_key.encrypt(
            key,
            padding.OAEP(
                mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None
            ),
        )
        return {
            "id": message_id,
            "type": "chaski.sealed.v1",
            "source": "chaski://sealed",
            "payload": {
                "stream_id": stream_id,
                "version": self.version,
                "wrapped_key": _encode(wrapped),
                "nonce": _encode(nonce),
                "ciphertext": _encode(ciphertext),
            },
        }


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class VaultTransit:
    """Transit RSA key at an operator-configured path. Never export private keys."""

    def __init__(
        self,
        address: str,
        key_name: str,
        token: str,
        *,
        mount: str = "transit",
        timeout: float = 10,
    ):
        url = urllib.parse.urlsplit(address)
        if (
            not url.hostname
            or url.username
            or url.password
            or url.fragment
            or url.query
            or not token
        ):
            raise ValueError("invalid Vault address or missing token")
        if url.scheme != "https" and not (
            url.scheme == "http" and url.hostname in ("127.0.0.1", "::1")
        ):
            raise ValueError("Vault requires HTTPS outside loopback")
        if not all(re.fullmatch(r"[A-Za-z0-9_-]+", s) for s in [key_name, mount]):
            raise ValueError("invalid Vault mount or key name")
        self._base = address.rstrip("/") + "/v1/" + mount
        self._name = key_name
        self._token = token
        self._timeout = timeout
        self._http = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), _NoRedirect()
        )

    def _call(self, operation: str, body: dict | None = None) -> dict:
        req = urllib.request.Request(
            f"{self._base}/{operation}/{self._name}",
            data=None if body is None else json.dumps(body).encode(),
            headers={"X-Vault-Token": self._token, "Content-Type": "application/json"},
        )
        with self._http.open(req, timeout=self._timeout) as response:
            return json.loads(response.read(1048576))["data"]

    def recipient(self) -> Recipient:
        info = self._call("keys")
        version = info["latest_version"]
        public = serialization.load_pem_public_key(
            info["keys"][str(version)]["public_key"].encode()
        )
        if not isinstance(public, rsa.RSAPublicKey):
            raise TypeError("Vault Transit RSA key required")
        return Recipient(version, public)

    def open(self, stream_id: str, event: dict[str, Any]) -> dict[str, Any]:
        """Use an independently trusted stream ID and the configured Vault key."""
        frame = event["payload"]
        if event["type"] != "chaski.sealed.v1" or frame["stream_id"] != stream_id:
            raise ValueError("unexpected type or stream")
        version = frame["version"]
        aad = _aad(stream_id, event["id"], version)
        wrapped = base64.b64decode(frame["wrapped_key"], validate=True)
        nonce = base64.b64decode(frame["nonce"], validate=True)
        ciphertext = base64.b64decode(frame["ciphertext"], validate=True)
        if (
            len(wrapped) not in (256, 384, 512)
            or len(nonce) != 12
            or len(ciphertext) <= 16
        ):
            raise ValueError("malformed sealed envelope")
        result = self._call(
            "decrypt", {"ciphertext": f"vault:v{version}:{_encode(wrapped)}"}
        )
        key = base64.b64decode(result["plaintext"], validate=True)
        if len(key) != 32:
            raise ValueError("invalid data key")
        decoded = json.loads(AESGCM(key).decrypt(nonce, ciphertext, aad))
        if not isinstance(decoded, dict):
            raise TypeError("expected an agent event")
        return decoded
