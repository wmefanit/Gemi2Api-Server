from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Barrier
from types import MappingProxyType

import pytest


@pytest.fixture
def api():
    import safeledger
    import safeledger.ledger

    return safeledger.Ledger, safeledger.ledger


def field(record, name):
    return record[name] if isinstance(record, Mapping) else getattr(record, name)


def assert_state(ledger, balances, history):
    assert dict(ledger.balances()) == balances
    assert list(ledger.history()) == list(history)


def test_mapping_constructor_and_atomic_post(api):
    Ledger, _ = api
    initial = {'a': 100, 'b': 20}
    ledger = Ledger(initial_balances=MappingProxyType(initial))
    initial['a'] = 1
    assert_state(ledger, {'a': 100, 'b': 20}, [])
    record = ledger.transfer(source='a', destination='b', amount=100, request_id='cut')
    assert (field(record, 'source'), field(record, 'destination'), field(record, 'amount'),
            field(record, 'request_id')) == ('a', 'b', 100, 'cut')
    assert_state(ledger, {'a': 0, 'b': 120}, [record])


@pytest.mark.parametrize('initial', [None, [('a', 1)], {'': 1}, {None: 1}, {'a': -1},
                                    {'a': True}, {'a': False}, {'a': 1.0}, {'a': Decimal(1)}])
def test_invalid_initial_balances(api, initial):
    Ledger, _ = api
    with pytest.raises(Exception):
        Ledger(initial)


@pytest.mark.parametrize('source,destination,amount,request_id', [
    ('a', 'a', 1, 'one'), ('?', 'b', 1, 'one'), ('a', '?', 1, 'one'),
    ('', 'b', 1, 'one'), ('a', None, 1, 'one'),
    ('a', 'b', True, 'one'), ('a', 'b', False, 'one'), ('a', 'b', 0, 'one'),
    ('a', 'b', -1, 'one'), ('a', 'b', 1.0, 'one'), ('a', 'b', Decimal(1), 'one'),
    ('a', 'b', '1', 'one'), ('a', 'b', 1, ''), ('a', 'b', 1, 7), ('a', 'b', 1, None),
])
def test_invalid_transfer_does_not_commit(api, source, destination, amount, request_id):
    Ledger, _ = api
    ledger = Ledger({'a': 40, 'b': 10})
    with pytest.raises(Exception):
        ledger.transfer(source, destination, amount, request_id)
    assert_state(ledger, {'a': 40, 'b': 10}, [])
    ledger.transfer('a', 'b', 5, 'one')
    assert_state(ledger, {'a': 35, 'b': 15}, ledger.history('a'))
    assert len(ledger.history()) == 1


def test_idempotency_and_conflicts(api):
    Ledger, module = api
    ledger = Ledger({'a': 40, 'b': 20, 'c': 12})
    record = ledger.transfer('a', 'b', 40, 'replay')
    assert ledger.transfer('a', 'b', 40, 'replay') == record
    from safeledger import __dict__ as public

    conflict = getattr(module, 'DuplicateRequestError', public.get('DuplicateRequestError'))
    assert isinstance(conflict, type) and issubclass(conflict, Exception)
    for payload in [('a', 'b', 41), ('a', 'c', 40), ('b', 'c', 40)]:
        with pytest.raises(conflict):
            ledger.transfer(*payload, 'replay')
        assert_state(ledger, {'a': 0, 'b': 60, 'c': 12}, [record])


def test_insufficient_funds_is_atomic_and_allows_retry(api):
    Ledger, _ = api
    ledger = Ledger({'a': 10, 'b': 20})
    with pytest.raises(Exception):
        ledger.transfer('a', 'b', 11, 'retry')
    assert_state(ledger, {'a': 10, 'b': 20}, [])
    grant = ledger.transfer('b', 'a', 1, 'grant')
    retry = ledger.transfer('a', 'b', 11, 'retry')
    assert_state(ledger, {'a': 0, 'b': 30}, [grant, retry])


def test_immutable_history_filter_and_snapshot_isolation(api):
    Ledger, _ = api
    ledger = Ledger({'a': 10, 'b': 20, 'c': 30})
    first = ledger.transfer('a', 'b', 4, 'first')
    balances_at_first, history_at_first = ledger.balances(), ledger.history()
    second = ledger.transfer('c', 'a', 2, 'second')
    third = ledger.transfer('b', 'c', 1, 'third')
    assert dict(balances_at_first) == {'a': 6, 'b': 24, 'c': 30}
    assert list(history_at_first) == [first]
    assert list(ledger.history(account='a')) == [first, second]
    assert list(ledger.history(account='c')) == [second, third]
    with pytest.raises((TypeError, AttributeError)):
        history_at_first[0] = third
    with pytest.raises((TypeError, AttributeError)):
        if isinstance(history_at_first[0], Mapping):
            history_at_first[0]['amount'] = 9
        else:
            history_at_first[0].amount = 9
    try:
        balances_at_first['a'] = 999
    except (TypeError, AttributeError):
        pass
    assert_state(ledger, {'a': 8, 'b': 23, 'c': 29}, [first, second, third])


def test_concurrent_duplicate_requests_commit_once(api):
    Ledger, _ = api
    ledger = Ledger({'a': 100, 'b': 0})
    start = Barrier(16, timeout=6)

    def transfer(_):
        start.wait()
        return ledger.transfer('a', 'b', 30, 'duplicate')

    with ThreadPoolExecutor(max_workers=16) as pool:
        records = list(pool.map(transfer, range(16)))
    assert all(record == records[0] for record in records)
    assert_state(ledger, {'a': 70, 'b': 30}, records[:1])


def test_concurrent_transfers_and_snapshots_preserve_total(api):
    Ledger, _ = api
    ledger = Ledger({'a': 5000, 'b': 5000})
    start = Barrier(16, timeout=6)

    def batch(worker):
        start.wait()
        source, destination = ('a', 'b') if worker % 2 else ('b', 'a')
        for i in range(90):
            ledger.transfer(source, destination, 1, f'{worker}-{i}')
            snap = ledger.balances()
            assert sum(snap.values()) == 10000 and min(snap.values()) >= 0

    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(batch, range(16)))
    assert dict(ledger.balances()) == {'a': 5000, 'b': 5000}
    records = ledger.history()
    assert len(records) == 1440
    assert len({field(record, 'request_id') for record in records}) == 1440
