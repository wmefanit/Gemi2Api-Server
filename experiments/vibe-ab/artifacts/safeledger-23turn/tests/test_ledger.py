from concurrent.futures import ThreadPoolExecutor
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest
from safeledger import (
    DuplicateRequestError,
    InsufficientFundsError,
    InvalidInputError,
    Ledger,
    SafeLedgerError,
)


def test_successful_transfer_updates_both_accounts_and_audit():
    ledger = Ledger({"alice": 1000, "bob": 200})
    result = ledger.transfer("alice", "bob", 125, "req-1")
    assert ledger.balances() == {"alice": 875, "bob": 325}
    assert result["request_id"] == "req-1"
    assert ledger.history() == (result,)
    with pytest.raises(TypeError):
        result["amount"] = 999  # type: ignore[index]


def test_insufficient_funds_is_atomic():
    ledger = Ledger({"alice": 10, "bob": 2})
    before = ledger.balances().copy()
    with pytest.raises(InsufficientFundsError):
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


def test_duplicate_request_conflict_raises():
    ledger = Ledger({"alice": 100, "bob": 100, "carol": 100})
    ledger.transfer("alice", "bob", 20, "dup-key")

    with pytest.raises(DuplicateRequestError):
        ledger.transfer("alice", "bob", 25, "dup-key")
    with pytest.raises(DuplicateRequestError):
        ledger.transfer("alice", "carol", 20, "dup-key")
    with pytest.raises(DuplicateRequestError):
        ledger.transfer("bob", "alice", 20, "dup-key")

    assert ledger.balances() == {"alice": 80, "bob": 120, "carol": 100}
    assert len(ledger.history()) == 1


def test_validation_and_booleans_rejected_without_mutation():
    with pytest.raises(InvalidInputError):
        Ledger({"": 10})  # type: ignore[dict-item]
    with pytest.raises(InvalidInputError):
        Ledger({"alice": -1})
    with pytest.raises(InvalidInputError):
        Ledger({"alice": True})  # type: ignore[dict-item]
    with pytest.raises(SafeLedgerError):
        Ledger({"alice": 1.5})  # type: ignore[dict-item]

    ledger = Ledger({"alice": 100, "bob": 100})
    with pytest.raises(InvalidInputError):
        ledger.transfer("alice", "alice", 10, "r-self")
    with pytest.raises(InvalidInputError):
        ledger.transfer("alice", "bob", 0, "r-zero")
    with pytest.raises(InvalidInputError):
        ledger.transfer("alice", "bob", -5, "r-neg")
    with pytest.raises(InvalidInputError):
        ledger.transfer("alice", "bob", True, "r-bool")  # type: ignore[arg-type]
    with pytest.raises(InvalidInputError):
        ledger.transfer("alice", "bob", 10, "")
    with pytest.raises(InvalidInputError):
        ledger.transfer("alice", "unknown", 10, "r-unk")

    assert ledger.balances() == {"alice": 100, "bob": 100}
    assert ledger.history() == ()


def test_snapshots_and_history_filter():
    ledger = Ledger({"alice": 100, "bob": 50, "carol": 25})
    tx1 = ledger.transfer("alice", "bob", 30, "t1")
    tx2 = ledger.transfer("bob", "carol", 10, "t2")

    snap = ledger.balances()
    snap["alice"] = 0
    assert ledger.balances()["alice"] == 70

    hist = ledger.history()
    assert isinstance(hist, tuple)
    assert hist == (tx1, tx2)
    assert ledger.history("bob") == (tx1, tx2)
    assert ledger.history("carol") == (tx2,)
    with pytest.raises(InvalidInputError):
        ledger.history("missing")


def test_concurrent_transfers_and_duplicate_requests():
    ledger = Ledger({"a": 1000, "b": 1000, "c": 1000})

    def do_transfer(i: int) -> None:
        src, dst = ("a", "b") if i % 3 == 0 else ("b", "c") if i % 3 == 1 else ("c", "a")
        ledger.transfer(src, dst, 5, f"tx-{i}")

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(do_transfer, range(90)))

    assert sum(ledger.balances().values()) == 3000
    assert len(ledger.history()) == 90

    def do_same_idempotent(_: int) -> dict[str, object]:
        return dict(ledger.transfer("a", "b", 50, "shared-idem"))

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(do_same_idempotent, range(16)))

    assert all(r == results[0] for r in results)
    assert ledger.balances()["a"] == 950
    assert ledger.balances()["b"] == 1050
    assert len(ledger.history()) == 91
