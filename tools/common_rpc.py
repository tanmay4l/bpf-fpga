from __future__ import annotations

import json
import random
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any


class RpcError(RuntimeError):
    pass


@dataclass
class RpcStats:
    retries: int = 0
    errors: int = 0


@dataclass
class RetryConfig:
    max_retries: int = 0
    backoff_base_ms: int = 100


class RpcClient:
    def __init__(
        self,
        *,
        rpc_url: str,
        timeout_s: float,
        retry: RetryConfig,
        stats: RpcStats | None = None,
    ) -> None:
        self._rpc_url = rpc_url
        self._timeout_s = timeout_s
        self._retry = retry
        self._stats = stats if stats is not None else RpcStats()
        self._request_id = 1

    def call(self, method: str, params: list[Any]) -> Any:
        attempt = 0
        while True:
            body = {
                "jsonrpc": "2.0",
                "id": self._request_id,
                "method": method,
                "params": params,
            }
            self._request_id += 1

            req = urllib.request.Request(
                self._rpc_url,
                data=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=self._timeout_s) as resp:
                    raw = resp.read().decode("utf-8")
                decoded = json.loads(raw)
                if "error" in decoded:
                    raise RpcError(f"RPC {method} error: {decoded['error']}")
                return decoded["result"]
            except urllib.error.HTTPError as exc:
                detail = exc.read().decode("utf-8", errors="replace")
                can_retry = exc.code in (429, 500, 502, 503, 504)
                if can_retry and attempt < self._retry.max_retries:
                    self._stats.retries += 1
                    _sleep_backoff(attempt, self._retry.backoff_base_ms)
                    attempt += 1
                    continue
                self._stats.errors += 1
                raise RpcError(f"RPC HTTP error {exc.code}: {detail}") from exc
            except urllib.error.URLError as exc:
                if attempt < self._retry.max_retries:
                    self._stats.retries += 1
                    _sleep_backoff(attempt, self._retry.backoff_base_ms)
                    attempt += 1
                    continue
                self._stats.errors += 1
                raise RpcError(f"RPC connection error: {exc}") from exc
            except RuntimeError:
                if attempt < self._retry.max_retries:
                    self._stats.retries += 1
                    _sleep_backoff(attempt, self._retry.backoff_base_ms)
                    attempt += 1
                    continue
                self._stats.errors += 1
                raise


def _sleep_backoff(attempt: int, backoff_base_ms: int) -> None:
    jitter_ms = random.randint(0, max(5, backoff_base_ms // 2))
    delay_s = ((2**attempt) * backoff_base_ms + jitter_ms) / 1000.0
    time.sleep(delay_s)
