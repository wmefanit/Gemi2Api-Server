from concurrent.futures import ThreadPoolExecutor
import sys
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
    with pytest.raises(ValueError):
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


@pytest.mark.parametrize("bad_balances", [None, [("alice", 10)], "alice"])
def test_init_rejects_non_mapping(bad_balances):
    with pytest.raises(TypeError):
        Ledger(bad_balances)


@pytest.mark.parametrize("bad_account", ["", "   ", 123, None])
def test_init_rejects_invalid_account_names(bad_account):
    with pytest.raises((TypeError, ValueError)):
        Ledger({bad_account: 100})


@pytest.mark.parametrize("bad_amount", [True, False, 10.5, 10.0, "100", None])
def test_init_rejects_non_int_and_bool_balances(bad_amount):
    with pytest.raises(TypeError):
        Ledger({"alice": bad_amount})


def test_init_rejects_negative_balance_and_accepts_zero_and_empty():
    with pytest.raises(ValueError):
        Ledger({"alice": -1})
    empty = Ledger({})
    assert empty.balances() == {}
    assert empty.history() == []
    zero = Ledger({"alice": 0})
    assert zero.balances() == {"alice": 0}


def test_init_copies_input_mapping():
    initial = {"alice": 100, "bob": 50}
    ledger = Ledger(initial)
    initial["alice"] = 9999
    initial["charlie"] = 500
    assert ledger.balances() == {"alice": 100, "bob": 50}


def test_transfer_validation_errors_do_not_mutate_state():
    ledger = Ledger({"alice": 100, "bob": 50})

    with pytest.raises(KeyError):
        ledger.transfer("unknown", "bob", 10, "r1")
    with pytest.raises(KeyError):
        ledger.transfer("alice", "unknown", 10, "r2")
    with pytest.raises(ValueError):
        ledger.transfer("alice", "alice", 10, "r3")
    with pytest.raises(ValueError):
        ledger.transfer("alice", "bob", 0, "r4")
    with pytest.raises(ValueError):
        ledger.transfer("alice", "bob", -5, "r5")
    for bad_amount in (True, False, 1.5, "10", None):
        with pytest.raises(TypeError):
            ledger.transfer("alice", "bob", bad_amount, "r6")
    for bad_req in ("", "   "):
        with pytest.raises(ValueError):
            ledger.transfer("alice", "bob", 10, bad_req)
    for bad_req in (None, 123):
        with pytest.raises(TypeError):
            ledger.transfer("alice", "bob", 10, bad_req)

    assert ledger.balances() == {"alice": 100, "bob": 50}
    assert ledger.history() == []


def test_insufficient_funds_raises_public_exception():
    ledger = Ledger({"alice": 10, "bob": 0})
    with pytest.raises(InsufficientFundsError):
        ledger.transfer("alice", "bob", 11, "r-insuff")
    assert ledger.balances() == {"alice": 10, "bob": 0}
    assert ledger.history() == []


def test_duplicate_request_conflict_raises_without_mutation():
    ledger = Ledger({"alice": 100, "bob": 50, "charlie": 0})
    first = ledger.transfer("alice", "bob", 25, "dup-1")

    with pytest.raises(DuplicateRequestError):
        ledger.transfer("alice", "bob", 26, "dup-1")
    with pytest.raises(DuplicateRequestError):
        ledger.transfer("alice", "charlie", 25, "dup-1")
    with pytest.raises(DuplicateRequestError):
        ledger.transfer("bob", "alice", 25, "dup-1")

    assert ledger.balances() == {"alice": 75, "bob": 75, "charlie": 0}
    assert ledger.history() == [first]


def test_exact_replay_succeeds_even_if_balance_later_drops():
    ledger = Ledger({"alice": 100, "bob": 0})
    first = ledger.transfer("alice", "bob", 60, "r-first")
    ledger.transfer("alice", "bob", 40, "r-second")
    assert ledger.balances()["alice"] == 0
    replayed = ledger.transfer("alice", "bob", 60, "r-first")
    assert replayed == first
    assert ledger.balances() == {"alice": 0, "bob": 100}
    assert len(ledger.history()) == 2


def test_snapshots_and_records_are_isolated_and_immutable():
    ledger = Ledger({"alice": 100, "bob": 50, "charlie": 25})
    rec = ledger.transfer("alice", "bob", 30, "r-snap")

    bal = ledger.balances()
    bal["alice"] = 0
    bal["hacker"] = 9999
    assert ledger.balances() == {"alice": 70, "bob": 80, "charlie": 25}

    with pytest.raises(TypeError):
        rec["amount"] = 999

    hist = ledger.history()
    with pytest.raises(TypeError):
        hist[0]["amount"] = 999
    hist.append({"fake": True})
    assert len(ledger.history()) == 1


def test_history_filtering_by_source_or_destination():
    ledger = Ledger({"alice": 100, "bob": 50, "charlie": 25})
    r1 = ledger.transfer("alice", "bob", 10, "r1")
    r2 = ledger.transfer("bob", "charlie", 5, "r2")
    r3 = ledger.transfer("charlie", "alice", 2, "r3")

    assert ledger.history("alice") == [r1, r3]
    assert ledger.history("bob") == [r1, r2]
    assert ledger.history("charlie") == [r2, r3]
    assert ledger.history("unknown") == []


def test_concurrent_transfers_preserve_invariants():
    ledger = Ledger({"a": 1000, "b": 1000, "c": 1000, "d": 1000})
    initial_total = sum(ledger.balances().values())
    accounts = ["a", "b", "c", "d"]

    def worker(i):
        src = accounts[i % 4]
        dst = accounts[(i + 1) % 4]
        try:
            ledger.transfer(src, dst, 15, f"tx-{i}")
            return True
        except InsufficientFundsError:
            return False

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(worker, range(200)))

    succeeded = sum(1 for r in results if r)
    final_balances = ledger.balances()
    assert sum(final_balances.values()) == initial_total
    assert all(v >= 0 for v in final_balances.values())
    assert len(ledger.history()) == succeeded


def test_concurrent_duplicate_requests_create_single_record():
    ledger = Ledger({"alice": 1000, "bob": 0})

    def replay(_):
        return ledger.transfer("alice", "bob", 100, "same-concurrent-id")

    with ThreadPoolExecutor(max_workers=16) as pool:
        records = list(pool.map(replay, range(32)))

    first = records[0]
    assert all(r == first for r in records)
    assert ledger.balances() == {"alice": 900, "bob": 100}
    assert len(ledger.history()) == 1


def test_concurrent_reads_and_writes_see_consistent_snapshots():
    ledger = Ledger({"alice": 5000, "bob": 5000})

    def writer(i):
        if i % 2 == 0:
            ledger.transfer("alice", "bob", 10, f"w-{i}")
        else:
            ledger.transfer("bob", "alice", 10, f"w-{i}")

    def reader(_):
        for _ in range(25):
            bal = ledger.balances()
            assert sum(bal.values()) == 10000
            hist = ledger.history()
            assert isinstance(hist, list)

    with ThreadPoolExecutor(max_workers=12) as pool:
        write_futs = [pool.submit(writer, i) for i in range(100)]
        read_futs = [pool.submit(reader, i) for i in range(4)]
        for f in write_futs + read_futs:
            f.result()

    assert sum(ledger.balances().values()) == 10000
    assert len(ledger.history()) == 100
