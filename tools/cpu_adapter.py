from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

from common_rpc import RetryConfig, RpcClient, RpcError, RpcStats

def _stable_hash(value: Any) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _extract_base64_txn(get_tx_result: dict[str, Any] | None) -> str:
    if not get_tx_result:
        raise RuntimeError("getTransaction returned null")

    txn = get_tx_result.get("transaction")
    if not isinstance(txn, list) or len(txn) < 1:
        raise RuntimeError(f"Unexpected transaction shape from getTransaction: {txn!r}")

    base64_txn = txn[0]
    if not isinstance(base64_txn, str):
        raise RuntimeError("Transaction payload is not a base64 string")
    return base64_txn


def _result_from_simulate(sim_value: dict[str, Any], signature: str) -> dict[str, Any]:
    err = sim_value.get("err")
    logs = sim_value.get("logs") or []
    accounts = sim_value.get("accounts") or []
    units = sim_value.get("unitsConsumed")

    return {
        "status": "ok" if err is None else "error",
        "error": None if err is None else json.dumps(err, sort_keys=True),
        "computeUnits": int(units) if isinstance(units, int) else 0,
        "writeSetHash": _stable_hash(accounts),
        "logHash": _stable_hash(logs),
        "source": "cpu-rpc-simulate",
        "signature": signature,
    }


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="CPU reference adapter: fetch raw tx by signature and simulate via Solana RPC."
    )
    parser.add_argument(
        "--rpc-url",
        default="https://api.mainnet-beta.solana.com",
        help="Solana RPC endpoint for getTransaction/simulateTransaction",
    )
    parser.add_argument(
        "--commitment",
        default="confirmed",
        choices=("processed", "confirmed", "finalized"),
        help="Commitment used in RPC requests",
    )
    parser.add_argument(
        "--timeout-s",
        type=float,
        default=20.0,
        help="Per-request timeout in seconds",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=4,
        help="Max retry attempts on transient RPC errors (429/5xx/network)",
    )
    parser.add_argument(
        "--backoff-base-ms",
        type=int,
        default=120,
        help="Base exponential backoff delay in milliseconds",
    )
    parser.add_argument(
        "--cache-path",
        type=Path,
        default=None,
        help="Optional JSON file for signature->result cache",
    )
    return parser.parse_args(argv)


def _load_cache(cache_path: Path) -> dict[str, dict[str, Any]]:
    if not cache_path.exists():
        return {}
    raw = cache_path.read_text(encoding="utf-8").strip()
    if not raw:
        return {}
    decoded = json.loads(raw)
    return decoded if isinstance(decoded, dict) else {}


def _write_cache(cache_path: Path, cache: dict[str, dict[str, Any]]) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(json.dumps(cache, separators=(",", ":")), encoding="utf-8")


def _core_result_fields(
    *,
    status: str,
    error: str | None,
    compute_units: int,
    write_set_hash: str,
    log_hash: str,
) -> dict[str, Any]:
    return {
        "status": status,
        "error": error,
        "computeUnits": compute_units,
        "writeSetHash": write_set_hash,
        "logHash": log_hash,
    }


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    request = json.load(sys.stdin)
    signature = request.get("signature")
    if not isinstance(signature, str) or not signature:
        print(json.dumps({"status": "error", "error": "missing signature"}))
        return 0

    if args.max_retries < 0:
        print(json.dumps({"status": "error", "error": "--max-retries must be >= 0"}))
        return 0
    if args.backoff_base_ms <= 0:
        print(json.dumps({"status": "error", "error": "--backoff-base-ms must be > 0"}))
        return 0

    cache: dict[str, dict[str, Any]] = {}
    if args.cache_path is not None:
        try:
            cache = _load_cache(args.cache_path)
        except Exception as exc:
            print(
                json.dumps(
                    {
                        "status": "error",
                        "error": f"failed to load cache: {exc}",
                        "computeUnits": 0,
                        "writeSetHash": _stable_hash([]),
                        "logHash": _stable_hash([]),
                    }
                )
            )
            return 0
        cached = cache.get(signature)
        if isinstance(cached, dict):
            result = {
                **cached,
                "source": "cpu-rpc-simulate",
                "signature": signature,
                "adapterStats": {
                    "cacheHit": True,
                    "rpcRetries": 0,
                    "rpcErrors": 0,
                    "backendFailures": 0,
                },
            }
            sys.stdout.write(json.dumps(result))
            return 0

    rpc_stats = RpcStats()
    rpc = RpcClient(
        rpc_url=args.rpc_url,
        timeout_s=args.timeout_s,
        retry=RetryConfig(
            max_retries=args.max_retries,
            backoff_base_ms=args.backoff_base_ms,
        ),
        stats=rpc_stats,
    )
    cacheable = True
    try:
        get_tx = rpc.call(
            "getTransaction",
            [
                signature,
                {
                    "encoding": "base64",
                    "commitment": args.commitment,
                    "maxSupportedTransactionVersion": 0,
                },
            ],
        )
        tx_b64 = _extract_base64_txn(get_tx)
        sim = rpc.call(
            "simulateTransaction",
            [
                tx_b64,
                {
                    "encoding": "base64",
                    "replaceRecentBlockhash": True,
                    "sigVerify": False,
                    "commitment": args.commitment,
                },
            ],
        )
        sim_value = sim.get("value") if isinstance(sim, dict) else None
        if not isinstance(sim_value, dict):
            raise RuntimeError(f"Unexpected simulateTransaction shape: {sim!r}")
        core = _result_from_simulate(sim_value, signature)
    except Exception as exc:
        err_text = str(exc)
        if isinstance(exc, RpcError):
            cacheable = False
        core = _core_result_fields(
            status="error",
            error=err_text,
            compute_units=0,
            write_set_hash=_stable_hash([]),
            log_hash=_stable_hash([]),
        )

    result = {
        **core,
        "source": "cpu-rpc-simulate",
        "signature": signature,
        "adapterStats": {
            "cacheHit": False,
            "rpcRetries": rpc_stats.retries,
            "rpcErrors": rpc_stats.errors,
            "backendFailures": 0,
        },
    }

    if args.cache_path is not None:
        if cacheable:
            cache[signature] = _core_result_fields(
                status=str(core.get("status")),
                error=core.get("error"),
                compute_units=int(core.get("computeUnits", 0)),
                write_set_hash=str(core.get("writeSetHash")),
                log_hash=str(core.get("logHash")),
            )
            try:
                _write_cache(args.cache_path, cache)
            except Exception as exc:
                print(f"warning: cache write failed: {exc}", file=sys.stderr)

    sys.stdout.write(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
