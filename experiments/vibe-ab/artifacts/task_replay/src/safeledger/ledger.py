"""Thread-safe, idempotent in-memory account ledger."""

from collections.abc import Mapping
from threading import RLock
from types import MappingProxyType


class InsufficientFundsError(ValueError):
    """Raised when a source account lacks enough funds for a transfer."""


class DuplicateRequestError(ValueError):
    """Raised when a request_id is reused with a different transfer payload."""


def _validate_account_name(name, label="account"):
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"{label} must be a non-empty string")


def _validate_int_cents(value, label="amount", *, allow_zero=False):
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{label} must be an integer (not bool)")
    if allow_zero:
        if value < 0:
            raise ValueError(f"{label} must be non-negative")
    elif value <= 0:
        raise ValueError(f"{label} must be positive")


class Ledger:
    def __init__(self, initial_balances):
        if not isinstance(initial_balances, Mapping):
            raise TypeError("initial_balances must be a mapping")

        validated = {}
        for account, balance in initial_balances.items():
            _validate_account_name(account, "account name")
            _validate_int_cents(balance, f"initial balance for {account!r}", allow_zero=True)
            validated[account] = balance

        self._lock = RLock()
        self._balances = validated
        self._history = []
        self._requests = {}

    def transfer(self, source, destination, amount, request_id):
        _validate_account_name(source, "source")
        _validate_account_name(destination, "destination")
        _validate_int_cents(amount, "amount", allow_zero=False)
        _validate_account_name(request_id, "request_id")

        if source == destination:
            raise ValueError("source and destination must be distinct")

        with self._lock:
            if source not in self._balances:
                raise KeyError(f"unknown source account: {source!r}")
            if destination not in self._balances:
                raise KeyError(f"unknown destination account: {destination!r}")

            existing = self._requests.get(request_id)
            if existing is not None:
                if (
                    existing["source"] != source
                    or existing["destination"] != destination
                    or existing["amount"] != amount
                ):
                    raise DuplicateRequestError(
                        f"request_id {request_id!r} already used with a different payload"
                    )
                return dict(existing)

            if self._balances[source] < amount:
                raise InsufficientFundsError(
                    f"insufficient funds in {source!r}: have {self._balances[source]}, need {amount}"
                )

            self._balances[source] -= amount
            self._balances[destination] += amount
            record = {
                "request_id": request_id,
                "source": source,
                "destination": destination,
                "amount": amount,
            }
            self._history.append(record)
            self._requests[request_id] = record
            return dict(record)

    def balances(self):
        with self._lock:
            return dict(self._balances)

    def history(self, account=None):
        if account is not None:
            _validate_account_name(account, "account")
        with self._lock:
            if account is None:
                records = self._history
            else:
                records = [
                    r
                    for r in self._history
                    if r["source"] == account or r["destination"] == account
                ]
            return [MappingProxyType(dict(r)) for r in records]
