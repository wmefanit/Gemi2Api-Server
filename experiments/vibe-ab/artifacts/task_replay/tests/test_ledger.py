import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest
from safeledger import DuplicateRequestError, InsufficientFundsError, Ledger


def test_successful_transfer_updates_both_accounts_and_audit():
    ledger = Ledger({"alice": 1000, "bob": 200})
    result = ledger.transfer("alice", "bob", 125, "req-1")
    assert ledger.balances() == {"alice": 875, "bob": 325}
    assert result["request_id"] == "req-1"
    assert ledger.history() == [result]


def test_insufficient_funds_is_atomic():
    ledger = Ledger({"alice": 10, "bob": 2})
    before = ledger.balances().copy()
    with pytest.raises(InsufficientFundsError):
        ledger.transfer("alice", "bob", 11, "req-2")
    assert ledger.balances() == before
    assert ledger.history() == []


def test_exact_request_replay_is_idempotent():
    ledger = Ledger({"alice": 100, "bob": 0})
    first = ledger.transfer("alice", "bob", 25, "same")
    second = ledger.transfer("alice", "bob", 25, "same")
    assert second == first
    assert ledger.balances() == {"alice": 75, "bob": 25}
    assert len(ledger.history()) == 1


def test_init_validation():
    with pytest.raises(TypeError):
        Ledger([("alice", 100)])
    for bad_name in ["", "   ", 123, None]:
        with pytest.raises(ValueError):
            Ledger({bad_name: 100})
    for bad_balance in [-1, True, False, 1.5, "10"]:
        with pytest.raises(ValueError):
            Ledger({"alice": bad_balance})


def test_transfer_validation_does_not_mutate_state():
    ledger = Ledger({"alice": 100, "bob": 50})
    with pytest.raises(KeyError):
        ledger.transfer("charlie", "bob", 10, "r1")
    with pytest.raises(KeyError):
        ledger.transfer("alice", "charlie", 10, "r2")
    with pytest.raises(ValueError):
        ledger.transfer("alice", "alice", 10, "r3")
    for bad_amount in [0, -10, True, False, 2.5, "5"]:
        with pytest.raises(ValueError):
            ledger.transfer("alice", "bob", bad_amount, "r4")
    for bad_req in ["", "  ", None, 42]:
        with pytest.raises(ValueError):
            ledger.transfer("alice", "bob", 10, bad_req)
    assert ledger.balances() == {"alice": 100, "bob": 50}
    assert ledger.history() == []


def test_duplicate_request_conflict_raises():
    ledger = Ledger({"alice": 100, "bob": 50, "carol": 25})
    ledger.transfer("alice", "bob", 20, "req-dup")
    with pytest.raises(DuplicateRequestError):
        ledger.transfer("alice", "bob", 21, "req-dup")
    with pytest.raises(DuplicateRequestError):
        ledger.transfer("alice", "carol", 20, "req-dup")
    with pytest.raises(DuplicateRequestError):
        ledger.transfer("bob", "alice", 20, "req-dup")
    assert ledger.balances() == {"alice": 80, "bob": 70, "carol": 25}
    assert len(ledger.history()) == 1


def test_snapshots_are_independent_and_history_is_immutable():
    ledger = Ledger({"alice": 100, "bob": 50, "carol": 10})
    r1 = ledger.transfer("alice", "bob", 30, "r1")
    r2 = ledger.transfer("bob", "carol", 15, "r2")

    snap = ledger.balances()
    snap["alice"] = 999999
    assert ledger.balances() == {"alice": 70, "bob": 65, "carol": 25}

    r1["amount"] = 999
    hist = ledger.history()
    assert hist[0]["amount"] == 30
    with pytest.raises(TypeError):
        hist[0]["amount"] = 999
    hist.clear()
    assert len(ledger.history()) == 2

    assert ledger.history("alice") == [ledger.history()[0]]
    assert ledger.history("bob") == ledger.history()
    assert [dict(r) for r in ledger.history("carol")] == [r2]


def test_concurrent_transfers_preserve_invariants():
    ledger = Ledger({"a": 1000, "b": 1000, "c": 1000})
    initial_total = sum(ledger.balances().values())
    pairs = [("a", "b"), ("b", "c"), ("c", "a")]

    def worker(i):
        src, dst = pairs[i % len(pairs)]
        try:
            ledger.transfer(src, dst, 7, f"tx-{i}")
            return True
        except InsufficientFundsError:
            return False

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(worker, range(300)))

    balances = ledger.balances()
    assert sum(balances.values()) == initial_total
    assert all(v >= 0 for v in balances.values())
    assert len(ledger.history()) == sum(1 for ok in results if ok)


def test_concurrent_duplicate_requests_create_single_record():
    ledger = Ledger({"alice": 500, "bob": 0})

    def replay(_):
        return ledger.transfer("alice", "bob", 50, "same-concurrent-id")

    with ThreadPoolExecutor(max_workers=16) as pool:
        records = list(pool.map(replay, range(50)))

    assert all(r == records[0] for r in records)
    assert ledger.balances() == {"alice": 450, "bob": 50}
    assert len(ledger.history()) == 1
