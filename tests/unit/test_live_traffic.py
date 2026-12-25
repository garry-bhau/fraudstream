import json
from collections import Counter
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from core.schemas import Payment
from generator.demo import check_results, read_warehouse, render, unique_rows
from generator.history import FRAUD_SCENARIOS
from generator.live import Sent, TrafficConfig, plan_traffic, send_payment, send_traffic, write_sent
from generator.world import build_world

CFG = TrafficConfig(seconds=20, rate=5, repeats=5, late=4)


@pytest.fixture(scope="module")
def plan():
    return plan_traffic(build_world(42, 200), CFG)


def test_schedule_is_repeatable_ordered_and_complete(plan):
    assert plan == plan_traffic(build_world(42, 200), CFG)
    assert [p.at for p in plan] == sorted(p.at for p in plan)
    assert set(FRAUD_SCENARIOS) < {p.scenario for p in plan}
    assert sum(p.repeat for p in plan) == 5
    assert sum(p.late_by_s > 600 and not p.repeat for p in plan) == 4


def test_planned_payments_match_the_schema(plan):
    now = datetime.now(UTC).isoformat()
    for p in plan:
        Payment.model_validate(p.body | {"event_time": now})


async def test_traffic_is_sent_with_identical_repeats(plan):
    bodies = []

    def answer(request):
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"decision": "approve"})

    async def no_wait(_):
        return None

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(answer), base_url="http://api"
    ) as client:
        sent = await send_traffic(client, plan, sleep=no_wait)
    assert len(sent) == len(bodies) == len(plan)
    by_id = {}
    for body in bodies:
        assert by_id.setdefault(body["transaction_id"], body) == body
    late = {s.transaction_id for s in sent if s.late}
    for i in late:
        age = datetime.now(UTC) - datetime.fromisoformat(by_id[i]["event_time"])
        assert age > timedelta(minutes=10)


async def test_retry_keeps_the_same_transaction_id():
    seen = []

    def answer(request):
        seen.append(json.loads(request.content)["transaction_id"])
        if len(seen) == 1:
            raise httpx.ConnectError("refused")
        return httpx.Response(503 if len(seen) == 2 else 200, json={})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(answer), base_url="http://api"
    ) as client:
        response = await send_payment(client, {"transaction_id": "a"})
    assert response.status_code == 200
    assert seen == ["a", "a", "a"]


def sent(i, **changes):
    values = {
        "transaction_id": i,
        "scenario": "normal",
        "late": False,
        "repeat": False,
        "status": 200,
        "decision": "approve",
        "latency_ms": 5.0,
    }
    return Sent(**(values | changes))


def row(i, **changes):
    return {
        "transaction_id": i,
        "decision": "approve",
        "is_late": False,
        "state_result": "applied",
        "scored_at": "2026-09-01T12:00:00Z",
        "processed_at": "2026-09-01T12:00:01+00:00",
    } | changes


GOOD_SENT = [sent("a"), sent("b", late=True), sent("a", repeat=True)]
GOOD_ROWS = [
    row("a"),
    row("a", state_result="duplicate", processed_at="2026-09-01T12:00:02+00:00"),
    row("b", is_late=True, state_result="late"),
]


def test_a_good_run_passes_every_check():
    view = unique_rows(GOOD_ROWS)
    checks = check_results(GOOD_SENT, view, dead=2, malformed=2)
    assert all(c.ok for c in checks)
    report = render(GOOD_SENT, len(GOOD_ROWS), view, checks)
    assert Counter(report.split())["PASS"] == len(checks)
    assert "3 raw, 2 after removing duplicates" in report


@pytest.mark.parametrize(
    ("requests", "rows", "dead", "failing"),
    [
        ([*GOOD_SENT, sent("c", status=503, decision=None)], GOOD_ROWS, 2, "request was answered"),
        ([*GOOD_SENT, sent("c")], GOOD_ROWS, 2, "reached the warehouse"),
        (GOOD_SENT, [row("a", decision="block"), GOOD_ROWS[2]], 2, "match the API"),
        ([*GOOD_SENT[:2], sent("a", repeat=True, decision="block")], GOOD_ROWS, 2, "original"),
        (GOOD_SENT, [row("a", state_result="duplicate"), GOOD_ROWS[2]], 2, "counted once"),
        (GOOD_SENT, [row("a"), row("b")], 2, "flagged"),
        (GOOD_SENT, GOOD_ROWS, 1, "dead-letter"),
    ],
)
def test_each_check_can_fail(requests, rows, dead, failing):
    checks = check_results(requests, unique_rows(rows), dead, malformed=2)
    assert any(failing in c.name and not c.ok for c in checks)


def test_half_written_rows_are_left_for_the_next_read(tmp_path):
    (tmp_path / "transactions-1.jsonl").write_text('{"a": 1}\n{"a": ')
    assert read_warehouse(tmp_path) == [{"a": 1}]


def test_sent_log(tmp_path):
    write_sent([sent("a")], tmp_path / "run" / "sent.jsonl")
    assert json.loads((tmp_path / "run" / "sent.jsonl").read_text())["transaction_id"] == "a"
