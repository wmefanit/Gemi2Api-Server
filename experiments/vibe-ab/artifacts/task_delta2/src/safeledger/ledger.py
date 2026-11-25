"""Thread-safe in-memory integer-cent ledger."""

from collections.abc import Mapping
import threading
from types import MappingProxyType


class InsufficientFundsError(ValueError):
    """Raised when a source account lacks enough funds for a transfer."""


class DuplicateRequestError(ValueError):
    """Raised when a request_id is reused with a different transfer payload."""


def _validate_non_empty_str(value, field_name):
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    if not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")


def _validate_int_cents(value, field_name):
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field_name} must be an integer (not bool)")


class Ledger:
    def __init__(self, initial_balances):
        if not isinstance(initial_balances, Mapping):
            raise TypeError("initial_balances must be a mapping")

        validated_balances = {}
        for account, balance in initial_balances.items():
            _validate_non_empty_str(account, "account")
            _validate_int_cents(balance, "balance")
            if balance < 0:
                raise ValueError("initial balance must be non-negative")
            validated_balances[account] = balance

        self._balances = validated_balances
        self._history = []
        self._requests = {}
        self._lock = threading.RLock()

    def transfer(self, source, destination, amount, request_id):
        _validate_non_empty_str(request_id, "request_id")
        if not isinstance(source, str):
            raise TypeError("source must be a string")
        if not isinstance(destination, str):
            raise TypeError("destination must be a string")
        _validate_int_cents(amount, "amount")
        if amount <= 0:
            raise ValueError("amount must be positive")

        with self._lock:
            if source not in self._balances:
                raise KeyError(f"unknown account: {source}")
            if destination not in self._balances:
                raise KeyError(f"unknown account: {destination}")
            if source == destination:
                raise ValueError("source and destination must be distinct")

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
                return existing

            if self._balances[source] < amount:
                raise InsufficientFundsError(
                    f"insufficient funds in {source!r}: available {self._balances[source]}, required {amount}"
                )

            self._balances[source] -= amount
            self._balances[destination] += amount
            record = MappingProxyType(
                {
                    "request_id": request_id,
                    "source": source,
                    "destination": destination,
                    "amount": amount,
                }
            )
            self._history.append(record)
            self._requests[request_id] = record
            return record

    def balances(self):
        with self._lock:
            return dict(self._balances)

    def history(self, account=None):
        with self._lock:
            if account is None:
                return list(self._history)
            return [
                record
                for record in self._history
                if record["source"] == account or record["destination"] == account
            ]
