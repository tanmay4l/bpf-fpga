from __future__ import annotations

import argparse
import hashlib
import json
import shlex
import subprocess
import sys
from typing import Any


def _stable_hash(value: Any) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "FPGA adapter shim. Forwards parity request JSON to a real FPGA executor "
            "command and returns normalized result JSON."
        )
    )
    parser.add_argument(
        "--backend-cmd",
        required=True,
        help=(
            "Command for FPGA executor bridge. It must read one JSON request from stdin "
            "and write one JSON response to stdout with status/error/computeUnits/"
            "writeSetHash/logHash fields."
        ),
    )
    parser.add_argument(
        "--backend-timeout-s",
        type=float,
        default=30.0,
        help="Maximum seconds to wait for backend command",
    )
    return parser.parse_args(argv)


def _normalize_response(raw: dict[str, Any], signature: str) -> dict[str, Any]:
    adapter_stats = raw.get("adapterStats")
    if not isinstance(adapter_stats, dict):
        adapter_stats = {
            "cacheHit": False,
            "rpcRetries": 0,
            "rpcErrors": 0,
            "backendFailures": 0,
        }
    return {
        "status": raw.get("status"),
        "error": raw.get("error"),
        "computeUnits": int(raw.get("computeUnits", 0))
        if isinstance(raw.get("computeUnits", 0), int)
        else 0,
        "writeSetHash": raw.get("writeSetHash") or _stable_hash([]),
        "logHash": raw.get("logHash") or _stable_hash([]),
        "source": "fpga-backend",
        "signature": signature,
        "adapterStats": adapter_stats,
    }


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    if args.backend_timeout_s <= 0:
        sys.stdout.write(
            json.dumps(
                {
                    "status": "error",
                    "error": "--backend-timeout-s must be > 0",
                    "computeUnits": 0,
                    "writeSetHash": _stable_hash([]),
                    "logHash": _stable_hash([]),
                    "source": "fpga-backend",
                    "signature": "",
                    "adapterStats": {
                        "cacheHit": False,
                        "rpcRetries": 0,
                        "rpcErrors": 0,
                        "backendFailures": 1,
                    },
                }
            )
        )
        return 0
    request = json.load(sys.stdin)
    signature = request.get("signature")
    if not isinstance(signature, str):
        signature = ""

    backend_argv = shlex.split(args.backend_cmd)
    if not backend_argv:
        error_result = {
            "status": "error",
            "error": "backend command is empty",
            "computeUnits": 0,
            "writeSetHash": _stable_hash([]),
            "logHash": _stable_hash([]),
            "source": "fpga-backend",
            "signature": signature,
            "adapterStats": {
                "cacheHit": False,
                "rpcRetries": 0,
                "rpcErrors": 0,
                "backendFailures": 1,
            },
        }
        sys.stdout.write(json.dumps(error_result))
        return 0

    try:
        proc = subprocess.run(
            backend_argv,
            text=True,
            input=json.dumps(request),
            capture_output=True,
            check=False,
            timeout=args.backend_timeout_s,
        )
    except subprocess.TimeoutExpired:
        error_result = {
            "status": "error",
            "error": f"backend timed out after {args.backend_timeout_s}s",
            "computeUnits": 0,
            "writeSetHash": _stable_hash([]),
            "logHash": _stable_hash([]),
            "source": "fpga-backend",
            "signature": signature,
            "adapterStats": {
                "cacheHit": False,
                "rpcRetries": 0,
                "rpcErrors": 0,
                "backendFailures": 1,
            },
        }
        sys.stdout.write(json.dumps(error_result))
        return 0
    if proc.returncode != 0:
        error_result = {
            "status": "error",
            "error": f"backend failed with code {proc.returncode}: {proc.stderr.strip()}",
            "computeUnits": 0,
            "writeSetHash": _stable_hash([]),
            "logHash": _stable_hash([]),
            "source": "fpga-backend",
            "signature": signature,
            "adapterStats": {
                "cacheHit": False,
                "rpcRetries": 0,
                "rpcErrors": 0,
                "backendFailures": 1,
            },
        }
        sys.stdout.write(json.dumps(error_result))
        return 0

    try:
        backend_raw = json.loads(proc.stdout)
    except json.JSONDecodeError:
        error_result = {
            "status": "error",
            "error": f"backend returned non-JSON output: {proc.stdout[:200]}",
            "computeUnits": 0,
            "writeSetHash": _stable_hash([]),
            "logHash": _stable_hash([]),
            "source": "fpga-backend",
            "signature": signature,
            "adapterStats": {
                "cacheHit": False,
                "rpcRetries": 0,
                "rpcErrors": 0,
                "backendFailures": 1,
            },
        }
        sys.stdout.write(json.dumps(error_result))
        return 0

    sys.stdout.write(json.dumps(_normalize_response(backend_raw, signature)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
