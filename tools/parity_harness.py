from __future__ import annotations

import argparse
import json
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass
class TxCase:
    slot: int
    signature: str
    transaction: dict[str, Any]


def load_cases(capture_jsonl: Path, limit: int | None) -> list[TxCase]:
    cases: list[TxCase] = []
    with capture_jsonl.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            block = json.loads(line)
            slot = int(block["slot"])
            for tx in block.get("transactions", []):
                signatures = tx.get("transaction", {}).get("signatures") or []
                signature = signatures[0] if signatures else f"slot-{slot}-unknown"
                cases.append(TxCase(slot=slot, signature=signature, transaction=tx))
                if limit is not None and len(cases) >= limit:
                    return cases
    return cases


def run_executor(
    command: str, request_payload: dict[str, Any], *, timeout_s: float
) -> dict[str, Any]:
    argv = shlex.split(command)
    if not argv:
        raise RuntimeError("executor command is empty")
    try:
        proc = subprocess.run(
            argv,
            input=json.dumps(request_payload),
            text=True,
            capture_output=True,
            check=False,
            timeout=timeout_s,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f"executor timed out: command={command!r} timeout_s={timeout_s}"
            f" stdout={exc.stdout!r} stderr={exc.stderr!r}"
        ) from exc
    if proc.returncode != 0:
        raise RuntimeError(
            f"executor failed: command={command!r} code={proc.returncode}"
            f" stderr={proc.stderr.strip()!r}"
        )
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(
            f"executor returned invalid JSON: command={command!r}"
            f" stdout={proc.stdout[:300]!r}"
        ) from exc


def normalize_result(result: dict[str, Any]) -> dict[str, Any]:
    """
    Keep only deterministic comparison fields. Adapters should return:
      {
        "status": "ok|error",
        "error": "...",
        "computeUnits": 123,
        "writeSetHash": "hex",
        "logHash": "hex"
      }
    """
    return {
        "status": result.get("status"),
        "error": result.get("error"),
        "computeUnits": result.get("computeUnits"),
        "writeSetHash": result.get("writeSetHash"),
        "logHash": result.get("logHash"),
    }


def _default_side_stats() -> dict[str, int]:
    return {
        "cacheHits": 0,
        "cacheMisses": 0,
        "rpcRetries": 0,
        "rpcErrors": 0,
        "backendFailures": 0,
    }


def _extract_adapter_stats(result: dict[str, Any]) -> dict[str, Any]:
    stats = result.get("adapterStats")
    if not isinstance(stats, dict):
        return {
            "cacheHit": False,
            "rpcRetries": 0,
            "rpcErrors": 0,
            "backendFailures": 0,
        }
    return {
        "cacheHit": bool(stats.get("cacheHit", False)),
        "rpcRetries": int(stats.get("rpcRetries", 0))
        if isinstance(stats.get("rpcRetries", 0), int)
        else 0,
        "rpcErrors": int(stats.get("rpcErrors", 0))
        if isinstance(stats.get("rpcErrors", 0), int)
        else 0,
        "backendFailures": int(stats.get("backendFailures", 0))
        if isinstance(stats.get("backendFailures", 0), int)
        else 0,
    }


def _accumulate_stats(totals: dict[str, int], item: dict[str, Any]) -> None:
    if bool(item.get("cacheHit", False)):
        totals["cacheHits"] += 1
    else:
        totals["cacheMisses"] += 1
    totals["rpcRetries"] += int(item.get("rpcRetries", 0))
    totals["rpcErrors"] += int(item.get("rpcErrors", 0))
    totals["backendFailures"] += int(item.get("backendFailures", 0))


def _is_semantically_ok(result: dict[str, Any]) -> bool:
    status = result.get("status")
    error = result.get("error")
    return status == "ok" and (error is None or error == "")


def _executor_failure_result(error: str) -> dict[str, Any]:
    return {
        "status": "error",
        "error": error,
        "computeUnits": 0,
        "writeSetHash": "",
        "logHash": "",
        "adapterStats": {
            "cacheHit": False,
            "rpcRetries": 0,
            "rpcErrors": 0,
            "backendFailures": 1,
        },
    }


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run deterministic parity checks between CPU and FPGA executors."
    )
    parser.add_argument(
        "--capture",
        type=Path,
        required=True,
        help="JSONL output created by rpc_replay_capture.py",
    )
    parser.add_argument(
        "--cpu-cmd",
        required=True,
        help="Shell command for CPU executor adapter (reads JSON on stdin, writes JSON to stdout)",
    )
    parser.add_argument(
        "--fpga-cmd",
        required=True,
        help="Shell command for FPGA executor adapter (reads JSON on stdin, writes JSON to stdout)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=100,
        help="Maximum number of transactions to compare",
    )
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="Stop on first mismatch",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=Path("data/parity-report.json"),
        help="Where to write parity report JSON",
    )
    parser.add_argument(
        "--inter-case-sleep-ms",
        type=int,
        default=0,
        help="Optional sleep between transaction cases to reduce RPC burst rate",
    )
    parser.add_argument(
        "--executor-timeout-s",
        type=float,
        default=30.0,
        help="Max seconds to wait for each executor invocation",
    )
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    if args.limit <= 0:
        print("--limit must be > 0", file=sys.stderr)
        return 2
    if args.inter_case_sleep_ms < 0:
        print("--inter-case-sleep-ms must be >= 0", file=sys.stderr)
        return 2
    if args.executor_timeout_s <= 0:
        print("--executor-timeout-s must be > 0", file=sys.stderr)
        return 2

    cases = load_cases(args.capture, args.limit)
    mismatches: list[dict[str, Any]] = []
    checked = 0
    cpu_stats = _default_side_stats()
    fpga_stats = _default_side_stats()
    infra_noise_events = 0
    non_ok_cases = 0

    for case in cases:
        request_payload = {
            "slot": case.slot,
            "signature": case.signature,
            "transaction": case.transaction,
        }

        try:
            cpu_raw = run_executor(
                args.cpu_cmd, request_payload, timeout_s=args.executor_timeout_s
            )
        except RuntimeError as exc:
            cpu_raw = _executor_failure_result(str(exc))
        try:
            fpga_raw = run_executor(
                args.fpga_cmd, request_payload, timeout_s=args.executor_timeout_s
            )
        except RuntimeError as exc:
            fpga_raw = _executor_failure_result(str(exc))
        cpu = normalize_result(cpu_raw)
        fpga = normalize_result(fpga_raw)
        cpu_item_stats = _extract_adapter_stats(cpu_raw)
        fpga_item_stats = _extract_adapter_stats(fpga_raw)
        _accumulate_stats(cpu_stats, cpu_item_stats)
        _accumulate_stats(fpga_stats, fpga_item_stats)
        if (
            cpu_item_stats["rpcErrors"] > 0
            or fpga_item_stats["rpcErrors"] > 0
            or cpu_item_stats["backendFailures"] > 0
            or fpga_item_stats["backendFailures"] > 0
        ):
            infra_noise_events += 1
        checked += 1

        cpu_ok = _is_semantically_ok(cpu)
        fpga_ok = _is_semantically_ok(fpga)
        if not (cpu_ok and fpga_ok):
            non_ok_cases += 1
            mismatch = {
                "slot": case.slot,
                "signature": case.signature,
                "reason": "non_ok_status",
                "cpu": cpu,
                "fpga": fpga,
                "cpuAdapterStats": cpu_item_stats,
                "fpgaAdapterStats": fpga_item_stats,
            }
            mismatches.append(mismatch)
            if args.fail_fast:
                break
            if args.inter_case_sleep_ms > 0:
                time.sleep(args.inter_case_sleep_ms / 1000.0)
            continue

        if cpu != fpga:
            mismatch = {
                "slot": case.slot,
                "signature": case.signature,
                "reason": "parity_diff",
                "cpu": cpu,
                "fpga": fpga,
                "cpuAdapterStats": cpu_item_stats,
                "fpgaAdapterStats": fpga_item_stats,
            }
            mismatches.append(mismatch)
            if args.fail_fast:
                break
        if args.inter_case_sleep_ms > 0:
            time.sleep(args.inter_case_sleep_ms / 1000.0)

    report = {
        "checked": checked,
        "mismatchCount": len(mismatches),
        "infraNoiseEvents": infra_noise_events,
        "nonOkCases": non_ok_cases,
        "stats": {
            "cpu": cpu_stats,
            "fpga": fpga_stats,
        },
        "mismatches": mismatches,
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(
        f"Parity run complete: checked={checked} mismatches={len(mismatches)} report={args.report}"
    )
    return 1 if mismatches else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
