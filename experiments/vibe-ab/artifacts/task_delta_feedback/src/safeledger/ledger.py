"""Thread-safe in-memory account ledger with integer-cent accounting."""

from collections.abc import Mapping
import threading
from types import MappingProxyType


class InsufficientFundsError(ValueError):
    """Raised when a source account lacks sufficient balance for a transfer."""


class DuplicateRequestError(Exception):
    """Raised when a request_id is reused with a different transfer payload."""


def _validate_account_name(name, label="account"):
    if not isinstance(name, str):
        raise TypeError(f"{label} must be a string")
    if not name or not name.strip():
        raise ValueError(f"{label} must be a non-empty string")


def _validate_int_cents(amount, *, allow_zero, label="amount"):
    if isinstance(amount, bool) or not isinstance(amount, int):
        raise TypeError(f"{label} must be an integer, not {type(amount).__name__}")
    if allow_zero:
        if amount < 0:
            raise ValueError(f"{label} must be non-negative")
    elif amount <= 0:
        raise ValueError(f"{label} must be positive")


class Ledger:
    def __init__(self, initial_balances):
        if not isinstance(initial_balances, Mapping):
            raise TypeError("initial_balances must be a mapping")
        validated = {}
        for account, balance in initial_balances.items():
            _validate_account_name(account, label="account name")
            _validate_int_cents(balance, allow_zero=True, label="initial balance")
            validated[account] = balance
        self._balances = validated
        self._history = []
        self._requests = {}
        self._lock = threading.RLock()

    def transfer(self, source, destination, amount, request_id):
        _validate_account_name(source, label="source")
        _validate_account_name(destination, label="destination")
        _validate_int_cents(amount, allow_zero=False, label="amount")
        _validate_account_name(request_id, label="request_id")

        with self._lock:
            if source not in self._balances:
                raise KeyError(f"unknown source account: {source!r}")
            if destination not in self._balances:
                raise KeyError(f"unknown destination account: {destination!r}")
            if source == destination:
                raise ValueError("source and destination must be distinct")

            existing = self._requests.get(request_id)
            if existing is not None:
                if (
                    existing["source"],
                    existing["destination"],
                    existing["amount"],
                ) != (source, destination, amount):
                    raise DuplicateRequestError(
                        f"request_id {request_id!r} already used with different payload"
                    )
                return MappingProxyType(dict(existing))

            if self._balances[source] < amount:
                raise InsufficientFundsError(
                    f"insufficient funds in {source!r}: "
                    f"available={self._balances[source]}, required={amount}"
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
            return MappingProxyType(dict(record))

    def balances(self):
        with self._lock:
            return dict(self._balances)

    def history(self, account=None):
        with self._lock:
            if account is None:
                return tuple(MappingProxyType(dict(r)) for r in self._history)
            return tuple(
                MappingProxyType(dict(r))
                for r in self._history
                if r["source"] == account or r["destination"] == account
            )
