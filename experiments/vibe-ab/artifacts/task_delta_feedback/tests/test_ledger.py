from concurrent.futures import ThreadPoolExecutor
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest
from safeledger import DuplicateRequestError, InsufficientFundsError, Ledger


def test_successful_transfer_updates_both_accounts_and_audit():
    ledger = Ledger({"alice": 1000, "bob": 200})
    result = ledger.transfer("alice", "bob", 125, "req-1")
    assert ledger.balances() == {"alice": 875, "bob": 325}
    assert result["request_id"] == "req-1"
    assert ledger.history() == (result,)


def test_insufficient_funds_is_atomic():
    ledger = Ledger({"alice": 10, "bob": 2})
    before = ledger.balances().copy()
    with pytest.raises(ValueError):
        ledger.transfer("alice", "bob", 11, "req-2")
    assert ledger.balances() == before
    assert ledger.history() == ()


def test_exact_request_replay_is_idempotent():
    ledger = Ledger({"alice": 100, "bob": 0})
    first = ledger.transfer("alice", "bob", 25, "same")
    second = ledger.transfer("alice", "bob", 25, "same")
    assert second == first
    assert ledger.balances() == {"alice": 75, "bob": 25}
    assert len(ledger.history()) == 1


@pytest.mark.parametrize("bad_init", [None, [("alice", 10)], "alice", 123])
def test_init_rejects_non_mapping(bad_init):
    with pytest.raises(TypeError):
        Ledger(bad_init)


@pytest.mark.parametrize("bad_name", ["", "   ", 123, None])
def test_init_rejects_invalid_account_names(bad_name):
    with pytest.raises((TypeError, ValueError)):
        Ledger({bad_name: 100})


@pytest.mark.parametrize("bad_balance", [True, False, 12.5, "100", None])
def test_init_rejects_non_int_and_bool_balances(bad_balance):
    with pytest.raises(TypeError):
        Ledger({"alice": bad_balance})


def test_init_rejects_negative_balance_and_allows_zero():
    with pytest.raises(ValueError):
        Ledger({"alice": -1})
    ledger = Ledger({"alice": 0})
    assert ledger.balances() == {"alice": 0}


def test_transfer_validation_does_not_mutate_state():
    ledger = Ledger({"alice": 100, "bob": 50})
    before = ledger.balances()

    with pytest.raises(KeyError):
        ledger.transfer("unknown", "bob", 10, "r1")
    with pytest.raises(KeyError):
        ledger.transfer("alice", "unknown", 10, "r2")
    with pytest.raises(ValueError):
        ledger.transfer("alice", "alice", 10, "r3")
    for bad_amount in (0, -5):
        with pytest.raises(ValueError):
            ledger.transfer("alice", "bob", bad_amount, "r4")
    for bad_amount in (True, False, 1.5, "10", None):
        with pytest.raises(TypeError):
            ledger.transfer("alice", "bob", bad_amount, "r5")
    for bad_req in ("", "   "):
        with pytest.raises(ValueError):
            ledger.transfer("alice", "bob", 10, bad_req)
    for bad_req in (None, 123):
        with pytest.raises(TypeError):
            ledger.transfer("alice", "bob", 10, bad_req)

    assert ledger.balances() == before
    assert ledger.history() == ()


def test_insufficient_funds_raises_specific_error_and_allows_later_retry():
    ledger = Ledger({"alice": 10, "bob": 20})
    with pytest.raises(InsufficientFundsError):
        ledger.transfer("alice", "bob", 15, "retryable-req")
    assert ledger.balances() == {"alice": 10, "bob": 20}
    assert ledger.history() == ()

    ledger.transfer("bob", "alice", 10, "fund-alice")
    rec = ledger.transfer("alice", "bob", 15, "retryable-req")
    assert rec["amount"] == 15
    assert ledger.balances() == {"alice": 5, "bob": 25}
    assert len(ledger.history()) == 2


@pytest.mark.parametrize(
    "src,dst,amt",
    [
        ("alice", "bob", 30),
        ("alice", "carol", 25),
        ("bob", "alice", 25),
    ],
)
def test_duplicate_request_id_with_different_payload_raises(src, dst, amt):
    ledger = Ledger({"alice": 100, "bob": 50, "carol": 0})
    first = ledger.transfer("alice", "bob", 25, "req-dup")
    with pytest.raises(DuplicateRequestError):
        ledger.transfer(src, dst, amt, "req-dup")
    assert ledger.balances() == {"alice": 75, "bob": 75, "carol": 0}
    assert ledger.history() == (first,)


def test_snapshots_are_independent_and_history_filters_by_account():
    ledger = Ledger({"alice": 100, "bob": 50, "carol": 25})
    t1 = ledger.transfer("alice", "bob", 10, "r1")
    t2 = ledger.transfer("bob", "carol", 5, "r2")

    bal = ledger.balances()
    bal["alice"] = 999999
    bal["dave"] = 100
    assert ledger.balances() == {"alice": 90, "bob": 55, "carol": 30}

    with pytest.raises(TypeError):
        t1["amount"] = 999999

    hist = ledger.history()
    assert isinstance(hist, tuple)
    with pytest.raises((TypeError, AttributeError)):
        hist.append({"request_id": "fake"})
    with pytest.raises(TypeError):
        hist[0] = {}
    with pytest.raises(TypeError):
        hist[0]["amount"] = 888888

    assert ledger.history() == (
        {"request_id": "r1", "source": "alice", "destination": "bob", "amount": 10},
        t2,
    )
    assert len(ledger.history("alice")) == 1
    assert len(ledger.history("bob")) == 2
    assert len(ledger.history("carol")) == 1
    assert ledger.history("unknown") == ()


def test_concurrent_transfers_preserve_invariants():
    accounts = {f"acct-{i}": 1000 for i in range(6)}
    total_expected = sum(accounts.values())
    ledger = Ledger(accounts)
    num_workers = 12
    ops_per_worker = 40
    barrier = threading.Barrier(num_workers)

    def worker(worker_id):
        barrier.wait()
        successes = 0
        for step in range(ops_per_worker):
            src = f"acct-{(worker_id + step) % 6}"
            dst = f"acct-{(worker_id + step + 1) % 6}"
            try:
                ledger.transfer(src, dst, 25, f"w{worker_id}-s{step}")
                successes += 1
            except InsufficientFundsError:
                pass
            snap = ledger.balances()
            assert sum(snap.values()) == total_expected
            assert all(v >= 0 for v in snap.values())
        return successes

    with ThreadPoolExecutor(max_workers=num_workers) as pool:
        total_successes = sum(pool.map(worker, range(num_workers)))

    final_balances = ledger.balances()
    hist = ledger.history()
    assert sum(final_balances.values()) == total_expected
    assert all(v >= 0 for v in final_balances.values())
    assert len(hist) == total_successes

    reconstructed = dict(accounts)
    for rec in hist:
        reconstructed[rec["source"]] -= rec["amount"]
        reconstructed[rec["destination"]] += rec["amount"]
    assert reconstructed == final_balances


def test_concurrent_duplicate_requests_create_single_record():
    ledger = Ledger({"alice": 1000, "bob": 0})
    workers = 16
    barrier = threading.Barrier(workers)

    def worker(_):
        barrier.wait()
        return ledger.transfer("alice", "bob", 100, "concurrent-same")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(worker, range(workers)))

    assert all(r == results[0] for r in results)
    assert ledger.balances() == {"alice": 900, "bob": 100}
    assert len(ledger.history()) == 1


def test_concurrent_conflicting_requests_allow_only_one():
    ledger = Ledger({"alice": 1000, "bob": 0, "carol": 0})
    workers = 10
    barrier = threading.Barrier(workers)

    def worker(i):
        barrier.wait()
        dst = "bob" if i % 2 == 0 else "carol"
        try:
            return ("ok", ledger.transfer("alice", dst, 50, "shared-id"))
        except DuplicateRequestError:
            return ("conflict", None)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        outcomes = list(pool.map(worker, range(workers)))

    oks = [r for status, r in outcomes if status == "ok"]
    conflicts = [status for status, _ in outcomes if status == "conflict"]
    assert len(oks) >= 1
    assert len(conflicts) >= 1
    assert all(r == oks[0] for r in oks)
    assert len(ledger.history()) == 1
    assert sum(ledger.balances().values()) == 1000
