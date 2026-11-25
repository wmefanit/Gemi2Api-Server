"""Thread-safe in-memory account ledger."""

from __future__ import annotations

from collections.abc import Mapping
from threading import RLock
from types import MappingProxyType
from typing import Any


class SafeLedgerError(Exception):
    """Base exception for SafeLedger errors."""


class DuplicateRequestError(SafeLedgerError, ValueError):
    """Raised when a request_id is reused with different transfer parameters."""


class InsufficientFundsError(SafeLedgerError, ValueError):
    """Raised when a transfer exceeds the source account's available balance."""


class InvalidInputError(SafeLedgerError, ValueError):
    """Raised when invalid arguments are supplied to ledger operations."""


def _is_valid_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_account_name(name: Any, label: str = "account") -> str:
    if not isinstance(name, str) or not name.strip():
        raise InvalidInputError(f"{label} must be a non-empty string")
    return name


def _validate_request_id(request_id: Any) -> str:
    if not isinstance(request_id, str) or not request_id.strip():
        raise InvalidInputError("request_id must be a non-empty string")
    return request_id


class Ledger:
    """Production-quality thread-safe in-memory ledger with integer-cent balances."""

    def __init__(self, initial_balances: Mapping[str, int]) -> None:
        if not isinstance(initial_balances, Mapping):
            raise InvalidInputError("initial_balances must be a mapping")

        validated_balances: dict[str, int] = {}
        for account, balance in initial_balances.items():
            acct_name = _validate_account_name(account, "account name")
            if acct_name in validated_balances:
                raise InvalidInputError(f"duplicate account name: {acct_name!r}")
            if not _is_valid_int(balance) or balance < 0:
                raise InvalidInputError(
                    f"initial balance for {acct_name!r} must be a non-negative integer"
                )
            validated_balances[acct_name] = balance

        self._lock = RLock()
        self._balances: dict[str, int] = validated_balances
        self._history: list[Mapping[str, Any]] = []
        self._requests: dict[str, tuple[tuple[str, str, int], Mapping[str, Any]]] = {}

    def transfer(
        self,
        source: str,
        destination: str,
        amount: int,
        request_id: str,
    ) -> Mapping[str, Any]:
        src = _validate_account_name(source, "source")
        dst = _validate_account_name(destination, "destination")
        req_id = _validate_request_id(request_id)

        if src == dst:
            raise InvalidInputError("source and destination must be distinct")
        if not _is_valid_int(amount) or amount <= 0:
            raise InvalidInputError("amount must be a positive integer")

        payload = (src, dst, amount)

        with self._lock:
            if req_id in self._requests:
                existing_payload, existing_record = self._requests[req_id]
                if existing_payload != payload:
                    raise DuplicateRequestError(
                        f"request_id {req_id!r} already used with different parameters"
                    )
                return existing_record

            if src not in self._balances or dst not in self._balances:
                raise InvalidInputError("unknown source or destination account")

            src_balance = self._balances[src]
            if src_balance < amount:
                raise InsufficientFundsError(
                    f"insufficient funds in {src!r}: balance={src_balance}, amount={amount}"
                )

            self._balances[src] = src_balance - amount
            self._balances[dst] = self._balances[dst] + amount

            record: Mapping[str, Any] = MappingProxyType(
                {
                    "request_id": req_id,
                    "source": src,
                    "destination": dst,
                    "amount": amount,
                }
            )
            self._history.append(record)
            self._requests[req_id] = (payload, record)
            return record

    def balances(self) -> dict[str, int]:
        with self._lock:
            return dict(self._balances)

    def history(self, account: str | None = None) -> tuple[Mapping[str, Any], ...]:
        with self._lock:
            if account is None:
                return tuple(self._history)
            acct = _validate_account_name(account, "account")
            if acct not in self._balances:
                raise InvalidInputError(f"unknown account: {acct!r}")
            return tuple(
                r for r in self._history if r["source"] == acct or r["destination"] == acct
            )
