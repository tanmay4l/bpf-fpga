from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import urllib.error
import urllib.request
from typing import Any

from common_rpc import RetryConfig, RpcClient, RpcStats

def _stable_hash(value: Any) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Real KV260 FPGA backend: fetch raw tx bytes and call "
            "kv260_sigv_daemon /v1/verify-transaction."
        )
    )
    parser.add_argument(
        "--rpc-url",
        default="https://api.mainnet-beta.solana.com",
        help="RPC endpoint for getTransaction(base64) fallback",
    )
    parser.add_argument(
        "--rpc-commitment",
        default="confirmed",
        choices=("processed", "confirmed", "finalized"),
        help="Commitment for getTransaction requests",
    )
    parser.add_argument(
        "--daemon-socket-path",
        default=None,
        help="Unix socket path for kv260_sigv_daemon (preferred when local to board)",
    )
    parser.add_argument(
        "--daemon-http-url",
        default=None,
        help="Optional HTTP endpoint for daemon bridge, e.g. http://127.0.0.1:8080",
    )
    parser.add_argument(
        "--ssh-host",
        default=None,
        help=(
            "Remote KV260 host for direct daemon access over SSH "
            "(e.g. 192.168.0.241). When set, requests are executed on remote."
        ),
    )
    parser.add_argument(
        "--ssh-user",
        default="root",
        help="SSH username used with --ssh-host (default: root)",
    )
    parser.add_argument(
        "--ssh-port",
        type=int,
        default=22,
        help="SSH port used with --ssh-host",
    )
    parser.add_argument(
        "--ssh-key-path",
        default=None,
        help="Optional SSH private key path for remote KV260 access",
    )
    parser.add_argument(
        "--ssh-connect-timeout-s",
        type=int,
        default=5,
        help="SSH connection timeout in seconds",
    )
    parser.add_argument(
        "--remote-daemon-socket-path",
        default="/run/kv260-sigv.sock",
        help="Unix socket path on remote KV260 host used with --ssh-host",
    )
    parser.add_argument(
        "--verify-mode",
        default="strict",
        choices=("strict", "agave_zebra"),
        help="verify_mode passed to kv260 daemon",
    )
    parser.add_argument(
        "--timeout-ms",
        type=int,
        default=5000,
        help="timeout_ms sent to kv260 daemon",
    )
    parser.add_argument(
        "--dispatch-limit",
        type=int,
        default=0,
        help="dispatch_limit sent to kv260 daemon",
    )
    parser.add_argument(
        "--job-timeout-cycles",
        type=int,
        default=0,
        help="job_timeout_cycles sent to kv260 daemon",
    )
    parser.add_argument(
        "--rpc-timeout-s",
        type=float,
        default=12.0,
        help="Per-request RPC timeout in seconds",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Max retries for transient RPC errors",
    )
    parser.add_argument(
        "--backoff-base-ms",
        type=int,
        default=120,
        help="Base exponential backoff in milliseconds",
    )
    return parser.parse_args(argv)


def _extract_signature(request: dict[str, Any]) -> str:
    signature = request.get("signature")
    if not isinstance(signature, str) or not signature:
        raise RuntimeError("missing signature in parity request payload")
    return signature


def _extract_base64_from_capture_tx(request: dict[str, Any]) -> str | None:
    tx = request.get("transaction")
    if not isinstance(tx, dict):
        return None
    tx_field = tx.get("transaction")
    # Some RPC encodings return transaction as [base64_data, "base64"].
    if isinstance(tx_field, list) and tx_field and isinstance(tx_field[0], str):
        return tx_field[0]
    return None


def _fetch_base64_transaction(
    rpc: RpcClient,
    signature: str,
    commitment: str,
) -> str:
    result = rpc.call(
        "getTransaction",
        [
            signature,
            {
                "encoding": "base64",
                "commitment": commitment,
                "maxSupportedTransactionVersion": 0,
            },
        ],
    )
    if not isinstance(result, dict):
        raise RuntimeError(f"unexpected getTransaction result type: {type(result)}")
    tx = result.get("transaction")
    if not isinstance(tx, list) or not tx or not isinstance(tx[0], str):
        raise RuntimeError(f"unexpected getTransaction payload shape: {tx!r}")
    return tx[0]


def _daemon_url(args: argparse.Namespace) -> str:
    if args.daemon_http_url:
        return f"{args.daemon_http_url.rstrip('/')}/v1/verify-transaction"
    return "http://localhost/v1/verify-transaction"


def _post_via_http(url: str, payload: dict[str, Any], timeout_s: float) -> tuple[int, str]:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return int(resp.status), resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        return int(exc.code), body


def _post_via_unix_socket(
    socket_path: str,
    payload: dict[str, Any],
    timeout_s: float,
) -> tuple[int, str]:
    try:
        proc = subprocess.run(
            [
                "curl",
                "--silent",
                "--show-error",
                "--write-out",
                "\n%{http_code}",
                "--max-time",
                str(timeout_s),
                "--unix-socket",
                socket_path,
                "-H",
                "content-type: application/json",
                "--data",
                json.dumps(payload),
                "http://localhost/v1/verify-transaction",
            ],
            text=True,
            capture_output=True,
            check=False,
            timeout=timeout_s + 3.0,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f"curl unix-socket request timed out after {timeout_s + 3.0:.1f}s"
        ) from exc
    if proc.returncode != 0:
        raise RuntimeError(f"curl unix-socket request failed: {proc.stderr.strip()}")
    if "\n" not in proc.stdout:
        raise RuntimeError("unexpected curl output while parsing HTTP status")
    body, status_text = proc.stdout.rsplit("\n", 1)
    return int(status_text.strip()), body


def _post_via_remote_ssh(
    args: argparse.Namespace,
    payload: dict[str, Any],
    timeout_s: float,
) -> tuple[int, str]:
    ssh_cmd: list[str] = [
        "ssh",
        "-p",
        str(args.ssh_port),
        "-o",
        f"ConnectTimeout={args.ssh_connect_timeout_s}",
        "-o",
        "BatchMode=yes",
    ]
    if args.ssh_key_path:
        ssh_cmd.extend(["-i", args.ssh_key_path])
    ssh_cmd.append(f"{args.ssh_user}@{args.ssh_host}")
    ssh_cmd.extend(
        [
            "curl",
            "--silent",
            "--show-error",
            "--write-out",
            "\\n%{http_code}",
            "--max-time",
            str(timeout_s),
            "--unix-socket",
            args.remote_daemon_socket_path,
            "-H",
            "content-type: application/json",
            "--data-binary",
            "@-",
            "http://localhost/v1/verify-transaction",
        ]
    )

    hard_timeout_s = (
        timeout_s + max(2.0, float(args.ssh_connect_timeout_s)) + 5.0
    )
    try:
        proc = subprocess.run(
            ssh_cmd,
            input=json.dumps(payload),
            text=True,
            capture_output=True,
            check=False,
            timeout=hard_timeout_s,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f"remote SSH daemon request timed out after {hard_timeout_s:.1f}s"
        ) from exc
    if proc.returncode != 0:
        raise RuntimeError(f"remote SSH daemon request failed: {proc.stderr.strip()}")
    if "\n" not in proc.stdout:
        raise RuntimeError("unexpected remote curl output while parsing HTTP status")
    body, status_text = proc.stdout.rsplit("\n", 1)
    return int(status_text.strip()), body


def _call_kv260_daemon(
    args: argparse.Namespace,
    tx_base64: str,
) -> dict[str, Any]:
    daemon_payload = {
        "transaction": {
            "encoding": "base64",
            "data": tx_base64,
        },
        "verify_mode": args.verify_mode,
        "timeout_ms": args.timeout_ms,
        "dispatch_limit": args.dispatch_limit,
        "job_timeout_cycles": args.job_timeout_cycles,
        "include_parse_summary": True,
    }

    timeout_s = max(1.0, (args.timeout_ms / 1000.0) + 1.0)
    if args.ssh_host:
        status_code, body = _post_via_remote_ssh(args, daemon_payload, timeout_s)
    elif args.daemon_socket_path:
        status_code, body = _post_via_unix_socket(
            args.daemon_socket_path,
            daemon_payload,
            timeout_s,
        )
    else:
        status_code, body = _post_via_http(_daemon_url(args), daemon_payload, timeout_s)

    try:
        decoded = json.loads(body)
    except json.JSONDecodeError:
        raise RuntimeError(f"kv260 daemon HTTP {status_code}: {body[:200]}")
    if status_code != 200:
        raise RuntimeError(
            f"kv260 daemon HTTP {status_code}: {decoded.get('error', decoded)}"
        )
    if not isinstance(decoded, dict):
        raise RuntimeError("kv260 daemon returned non-object JSON")
    if not bool(decoded.get("ok")):
        raise RuntimeError(f"kv260 daemon returned ok=false: {decoded}")
    return decoded


def _normalize_result(
    signature: str,
    daemon_response: dict[str, Any],
    rpc_stats: RpcStats,
) -> dict[str, Any]:
    verification = daemon_response.get("verification")
    hardware = daemon_response.get("hardware")
    if not isinstance(verification, dict) or not isinstance(hardware, dict):
        raise RuntimeError(
            "kv260 daemon response missing verification/hardware fields"
        )

    verified = bool(verification.get("verified"))
    hw_error = bool(hardware.get("error"))
    accepted = int(hardware.get("accepted_job_count", 0))
    jobs_dropped = int(hardware.get("jobs_dropped", 0))
    last_batch_cycles = int(hardware.get("last_batch_cycles", 0))

    status = "ok" if verified and not hw_error else "error"
    error = None
    if status != "ok":
        error = (
            f"verified={verified}, hw_error={hw_error}, "
            f"accepted={accepted}, jobs_dropped={jobs_dropped}, "
            f"error_code={hardware.get('error_code')}"
        )

    write_set_hash = _stable_hash(
        {
            "result_mask_hex": verification.get("result_mask_hex"),
            "result_bits": verification.get("result_bits"),
            "batch_id": hardware.get("batch_id"),
            "accepted_job_count": accepted,
            "jobs_dropped": jobs_dropped,
            "error_code": hardware.get("error_code"),
        }
    )
    log_hash = _stable_hash(
        {
            "request_id": daemon_response.get("request_id"),
            "verification": verification,
            "hardware": hardware,
            "parsed": daemon_response.get("parsed"),
        }
    )

    return {
        "status": status,
        "error": error,
        "computeUnits": last_batch_cycles,
        "writeSetHash": write_set_hash,
        "logHash": log_hash,
        "source": "kv260-fpga-daemon",
        "signature": signature,
        "adapterStats": {
            "cacheHit": False,
            "rpcRetries": rpc_stats.retries,
            "rpcErrors": rpc_stats.errors,
            "backendFailures": 0,
        },
    }


def _error_result(signature: str, error: str, rpc_stats: RpcStats) -> dict[str, Any]:
    return {
        "status": "error",
        "error": error,
        "computeUnits": 0,
        "writeSetHash": _stable_hash([]),
        "logHash": _stable_hash([]),
        "source": "kv260-fpga-daemon",
        "signature": signature,
        "adapterStats": {
            "cacheHit": False,
            "rpcRetries": rpc_stats.retries,
            "rpcErrors": rpc_stats.errors,
            "backendFailures": 1,
        },
    }


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    request = json.load(sys.stdin)
    signature = ""
    rpc_stats = RpcStats()

    try:
        signature = _extract_signature(request)
        rpc = RpcClient(
            rpc_url=args.rpc_url,
            timeout_s=args.rpc_timeout_s,
            retry=RetryConfig(
                max_retries=args.max_retries,
                backoff_base_ms=args.backoff_base_ms,
            ),
            stats=rpc_stats,
        )
        tx_base64 = _extract_base64_from_capture_tx(request)
        if tx_base64 is None:
            tx_base64 = _fetch_base64_transaction(
                rpc,
                signature=signature,
                commitment=args.rpc_commitment,
            )
        daemon_response = _call_kv260_daemon(args, tx_base64)
        result = _normalize_result(signature, daemon_response, rpc_stats)
    except Exception as exc:
        result = _error_result(signature, str(exc), rpc_stats)

    sys.stdout.write(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
