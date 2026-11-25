# SafeLedger

Implement a production-quality in-memory account ledger. Amounts are integer cents; public methods must be safe under concurrent calls.

## Acceptance contract

- `Ledger(initial_balances)` accepts a mapping of non-empty account names to non-negative integer-cent balances. Reject booleans as integers.
- `transfer(source, destination, amount, request_id)` requires known, distinct accounts; positive integer cents (not bool); and a non-empty string request id. Invalid input must not change balances or history.
- A successful transfer atomically debits/credits and appends exactly one audit record. Insufficient funds must not partially mutate state.
- Repeating the same request id with the same source, destination, and amount returns the original record without another mutation. Reusing an id with a different payload raises `DuplicateRequestError`.
- Concurrent transfers must preserve all invariants; concurrent duplicates still create one record.
- `balances()` returns an independent snapshot. `history(account=None)` returns an immutable snapshot and optionally filters by source or destination.
- Raise clear public exceptions for insufficient funds and idempotency conflicts. Preserve a small, dependency-free API.

Run the baseline tests before editing; add regression tests; run the entire suite after the last edit; inspect `git diff --check`, `git diff`, and `git status --short`.
