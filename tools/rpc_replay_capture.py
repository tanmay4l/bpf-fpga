from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from common_rpc import RetryConfig, RpcClient

@dataclass
class RpcConfig:
    rpc_url: str
    commitment: str
    timeout_s: float


def _get_slot(client: RpcClient, commitment: str) -> int:
    return int(client.call("getSlot", [{"commitment": commitment}]))


def _get_block(
    client: RpcClient, slot: int, commitment: str
) -> dict[str, Any] | None:
    return client.call(
        "getBlock",
        [
            slot,
            {
                "commitment": commitment,
                "encoding": "json",
                "transactionDetails": "full",
                "rewards": False,
                "maxSupportedTransactionVersion": 0,
            },
        ],
    )


def capture_recent_blocks(
    *,
    client: RpcClient,
    commitment: str,
    slots: int,
    sleep_between_requests_s: float,
) -> list[dict[str, Any]]:
    latest = _get_slot(client, commitment)
    start = max(0, latest - slots + 1)
    captured: list[dict[str, Any]] = []

    for slot in range(start, latest + 1):
        block = _get_block(client, slot, commitment)
        if block is None:
            continue

        transactions = block.get("transactions", [])
        captured.append(
            {
                "slot": slot,
                "blockhash": block.get("blockhash"),
                "parentSlot": block.get("parentSlot"),
                "blockTime": block.get("blockTime"),
                "transactionCount": len(transactions),
                "transactions": transactions,
            }
        )
        if sleep_between_requests_s > 0:
            time.sleep(sleep_between_requests_s)

    return captured


def write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, separators=(",", ":")))
            handle.write("\n")


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Capture real Solana replay blocks from RPC into JSONL."
    )
    parser.add_argument(
        "--rpc-url",
        default="https://api.mainnet-beta.solana.com",
        help="Solana RPC URL (default: mainnet-beta public endpoint)",
    )
    parser.add_argument(
        "--commitment",
        default="confirmed",
        choices=("processed", "confirmed", "finalized"),
        help="RPC commitment level",
    )
    parser.add_argument(
        "--slots",
        type=int,
        default=20,
        help="How many most-recent slots to capture",
    )
    parser.add_argument(
        "--sleep-ms",
        type=int,
        default=0,
        help="Optional delay between getBlock calls in milliseconds",
    )
    parser.add_argument(
        "--timeout-s",
        type=float,
        default=15.0,
        help="HTTP timeout for each RPC request in seconds",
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
        "--output",
        type=Path,
        default=Path("data/replay-slice.jsonl"),
        help="Output JSONL file path",
    )
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    if args.slots <= 0:
        print("--slots must be > 0", file=sys.stderr)
        return 2
    if args.max_retries < 0:
        print("--max-retries must be >= 0", file=sys.stderr)
        return 2
    if args.backoff_base_ms <= 0:
        print("--backoff-base-ms must be > 0", file=sys.stderr)
        return 2

    config = RpcConfig(
        rpc_url=args.rpc_url,
        commitment=args.commitment,
        timeout_s=args.timeout_s,
    )
    client = RpcClient(
        rpc_url=config.rpc_url,
        timeout_s=config.timeout_s,
        retry=RetryConfig(
            max_retries=args.max_retries,
            backoff_base_ms=args.backoff_base_ms,
        ),
    )

    records = capture_recent_blocks(
        client=client,
        commitment=config.commitment,
        slots=args.slots,
        sleep_between_requests_s=max(0.0, args.sleep_ms / 1000.0),
    )
    write_jsonl(args.output, records)

    tx_total = sum(int(rec.get("transactionCount", 0)) for rec in records)
    print(
        f"Captured {len(records)} blocks and {tx_total} transactions to {args.output}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
