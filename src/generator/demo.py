"""End-to-end demo: send live traffic, wait for the pipeline, then check every result."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import numpy as np
from google.api_core.exceptions import DeadlineExceeded
from google.cloud import pubsub_v1

from core.names import SUBSCRIPTION_DEAD_LETTER, TOPIC_SCORED
from generator.history import FRAUD_SCENARIOS, HistoryConfig
from generator.live import MALFORMED, Sent, TrafficConfig, plan_traffic, send_traffic, write_sent
from generator.world import build_world


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


def read_warehouse(folder: Path) -> list[dict[str, Any]]:
    """Every complete row the pipeline has written so far."""
    rows = []
    for path in sorted(folder.glob("transactions-*.jsonl")):
        text = path.read_text()
        rows += [json.loads(line) for line in text[: text.rfind("\n") + 1].splitlines()]
    return rows


def unique_rows(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The analytics view: one row per transaction, keeping the first processed."""
    view: dict[str, dict[str, Any]] = {}
    for row in sorted(rows, key=lambda r: r["processed_at"]):
        view.setdefault(row["transaction_id"], row)
    return view


def check_results(
    sent: list[Sent], view: dict[str, dict[str, Any]], dead: int, malformed: int
) -> list[Check]:
    accepted = {s.transaction_id: s for s in sent if s.status == 200 and not s.repeat}
    answers = defaultdict(set)
    for s in sent:
        answers[s.transaction_id].add(s.decision)
    late = {i for i, s in accepted.items() if s.late}
    flagged = {i for i, row in view.items() if row["is_late"]}
    missing = accepted.keys() - view.keys()
    disagree = sum(
        view[i]["decision"] != s.decision for i, s in accepted.items() if i not in missing
    )
    not_applied = [
        i for i, r in view.items() if not r["is_late"] and r["state_result"] != "applied"
    ]
    repeats = sum(s.repeat for s in sent)
    failed = sum(s.status != 200 for s in sent)
    changed = sum(len(a) > 1 for a in answers.values())
    return [
        Check("Every request was answered", failed == 0, f"{failed} failed of {len(sent)}"),
        Check(
            "Every decision reached the warehouse",
            not missing and len(view) == len(accepted),
            f"{len(view)} stored of {len(accepted)} payments",
        ),
        Check("Stored decisions match the API's answers", disagree == 0, f"{disagree} differ"),
        Check(
            "Repeated requests got the original decision",
            changed == 0,
            f"{changed} changed of {repeats} repeats",
        ),
        Check(
            "Each punctual payment was counted once in card state",
            not not_applied,
            f"{len(not_applied)} exceptions",
        ),
        Check(
            "Late payments were stored and flagged",
            late == flagged,
            f"{len(flagged)} flagged of {len(late)} sent late",
        ),
        Check(
            "Malformed messages went to the dead-letter topic",
            dead == malformed,
            f"{dead} of {malformed}",
        ),
    ]


def render(
    sent: list[Sent], rows: int, view: dict[str, dict[str, Any]], checks: list[Check]
) -> str:
    first = [s for s in sent if not s.repeat]
    p50, p95, p99 = np.percentile([s.latency_ms for s in sent], [50, 95, 99])
    delay = [
        (
            datetime.fromisoformat(r["processed_at"]) - datetime.fromisoformat(r["scored_at"])
        ).total_seconds()
        for r in view.values()
    ]
    lines = [
        "# Demo run",
        "",
        "Synthetic payments on local emulators. The timings describe this computer, not the cloud.",
        "",
        "| Check | Result | Detail |",
        "|---|---|---|",
        *(f"| {c.name} | {'PASS' if c.ok else '**FAIL**'} | {c.detail} |" for c in checks),
        "",
        "| Traffic | Payments | Approved | Review | Blocked |",
        "|---|---|---|---|---|",
    ]
    for name in ("normal", *FRAUD_SCENARIOS):
        group = [s for s in first if s.scenario == name]
        n = Counter(s.decision for s in group)
        kind = "" if name == "normal" else " (fraud)"
        lines.append(
            f"| {name.replace('_', ' ')}{kind} | {len(group)} "
            f"| {n['approve']} | {n['review']} | {n['block']} |"
        )
    lines += [
        "",
        f"- API response time: median {p50:.0f} ms, p95 {p95:.0f} ms, p99 {p99:.0f} ms",
        f"- Decision to updated card state: median {np.percentile(delay, 50) * 1000:.0f} ms, "
        f"p95 {np.percentile(delay, 95) * 1000:.0f} ms",
        f"- Warehouse rows: {rows} raw, {len(view)} after removing duplicates",
    ]
    return "\n".join(lines) + "\n"


async def wait_until_ready(client: httpx.AsyncClient, timeout_s: float = 180) -> dict[str, str]:
    deadline = time.monotonic() + timeout_s
    problem = ""
    while time.monotonic() < deadline:
        try:
            response = await client.get("/ready")
            if response.status_code == 200:
                ready: dict[str, str] = response.json()
                return ready
            problem = response.text
        except httpx.TransportError as error:
            problem = repr(error)
        await asyncio.sleep(1)
    raise TimeoutError(f"API not ready: {problem}")


def publish_malformed(project: str, count: int) -> None:
    publisher = pubsub_v1.PublisherClient()
    topic = publisher.topic_path(project, TOPIC_SCORED)
    for i in range(count):
        publisher.publish(topic, MALFORMED[i % len(MALFORMED)]).result(timeout=10)


def count_dead_letters(project: str, expected: int, timeout_s: float = 60) -> int:
    subscriber = pubsub_v1.SubscriberClient()
    subscription = subscriber.subscription_path(project, SUBSCRIPTION_DEAD_LETTER)
    seen: set[str] = set()
    deadline = time.monotonic() + timeout_s
    while len(seen) < expected and time.monotonic() < deadline:
        try:
            response = subscriber.pull(subscription=subscription, max_messages=100, timeout=10)
        except DeadlineExceeded:  # some servers answer this way when a queue is empty
            continue
        if response.received_messages:
            seen |= {m.message.message_id for m in response.received_messages}
            subscriber.acknowledge(
                subscription=subscription, ack_ids=[m.ack_id for m in response.received_messages]
            )
    return len(seen)


async def wait_for_rows(folder: Path, expected: set[str], timeout_s: float = 180) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        stored = {r["transaction_id"] for r in read_warehouse(folder)}
        if expected <= stored:
            await asyncio.sleep(3)  # let the last repeats arrive too
            return
        await asyncio.sleep(1)


async def run(args: argparse.Namespace) -> bool:
    history = HistoryConfig()
    cfg = TrafficConfig(seconds=args.seconds, rate=args.rate)
    planned = plan_traffic(build_world(history.seed, history.n_cards), cfg)
    async with httpx.AsyncClient(base_url=args.url, timeout=30) as client:
        ready = await wait_until_ready(client)
        print(f"API ready with model {ready['model']}. Sending {len(planned)} payments "
              f"over {cfg.seconds} seconds...", flush=True)  # fmt: skip
        publish_malformed(args.project, cfg.malformed)
        sent = await send_traffic(client, planned)
    write_sent(sent, args.out / "sent.jsonl")
    print("Traffic sent. Waiting for the pipeline...", flush=True)
    await wait_for_rows(args.warehouse, {s.transaction_id for s in sent if s.status == 200})
    dead = count_dead_letters(args.project, cfg.malformed)
    rows = read_warehouse(args.warehouse)
    if not rows:
        raise RuntimeError("the pipeline stored nothing; check its log")
    view = unique_rows(rows)
    checks = check_results(sent, view, dead, cfg.malformed)
    report = render(sent, len(rows), view, checks)
    (args.out / "demo_report.md").write_text(report)
    print("\n" + report, flush=True)
    return all(c.ok for c in checks)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--project", default="fraudstream-local")
    parser.add_argument("--warehouse", type=Path, default=Path("run/warehouse"))
    parser.add_argument("--out", type=Path, default=Path("run"))
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--rate", type=float, default=10.0)
    sys.exit(0 if asyncio.run(run(parser.parse_args())) else 1)


if __name__ == "__main__":
    main()
