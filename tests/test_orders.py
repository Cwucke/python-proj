from pathlib import Path
import sqlite3
import time
import asyncio
from uuid import uuid4

import pytest
from pydantic import ValidationError

import storage
from models.order import Order, OrderCreate, OrderStatus
import main
import resilience
from fastapi import HTTPException, Response
from resilience import CircuitBreaker, CircuitOpenError, PaymentDeclinedError, pay_with_resilience


@pytest.fixture(autouse=True)
def isolated_database(monkeypatch):
    test_db = Path(__file__).with_name("test_orders.db")
    monkeypatch.setattr(storage, "DB_PATH", test_db)
    storage.initialize_database()
    with storage.connect() as db:
        db.execute("DELETE FROM idempotency_keys")
        db.execute("DELETE FROM orders")
    resilience.payment_breaker.failures = 0
    resilience.payment_breaker.opened_at = None


def order_create(address="Yakutsk, Lenin street 1"):
    return OrderCreate.model_validate({
        "products": [{"product_id": "book-1", "quantity": 2}],
        "address": address,
    })


def run_inline(coroutine):
    """Run a coroutine when all potentially blocking awaits are mocked."""
    try:
        coroutine.send(None)
    except StopIteration as result:
        return result.value
    finally:
        coroutine.close()
    raise AssertionError("Unexpected async suspension in test")


async def immediate_sleep(_seconds):
    return None


async def inline_wait_for(awaitable, timeout):
    assert timeout == 0.5
    return run_inline(awaitable)


def make_order(address="Yakutsk, Lenin street 1"):
    data = order_create(address)
    return Order(
        id=uuid4(), products=data.products, address=data.address,
        status=OrderStatus.PAID,
    )


def test_order_request_validation_accepts_valid_items():
    data = order_create()
    assert data.products[0].product_id == "book-1"
    assert data.products[0].quantity == 2


@pytest.mark.parametrize("quantity", [0, -1])
def test_order_request_rejects_non_positive_quantity(quantity):
    with pytest.raises(ValidationError):
        OrderCreate.model_validate({
            "products": [{"product_id": "book-1", "quantity": quantity}],
            "address": "Yakutsk",
        })


def test_order_round_trips_through_sqlite():
    order = make_order()
    storage.save_order(order, "sqlite-1", storage.request_hash(order_create().model_dump_json()))
    assert storage.get_order(str(order.id)) == order


def test_missing_order_returns_none():
    assert storage.get_order(str(uuid4())) is None


def test_idempotency_key_round_trip_and_payload_hash():
    order = make_order()
    body_hash = storage.request_hash(order_create().model_dump_json())
    storage.save_order(order, "idem-1", body_hash)

    assert storage.find_idempotent("idem-1") == (body_hash, str(order.id))
    assert storage.request_hash(order_create().model_dump_json()) == body_hash
    assert storage.request_hash(order_create("different").model_dump_json()) != body_hash


def test_sqlite_rejects_duplicate_idempotency_key():
    first = make_order()
    storage.save_order(first, "duplicate", "hash-1")
    with pytest.raises(sqlite3.IntegrityError):
        storage.save_order(make_order(), "duplicate", "hash-2")


def test_circuit_breaker_starts_closed():
    assert CircuitBreaker().state == "closed"


def test_demo_reset_closes_payment_circuit():
    resilience.payment_breaker.failures = 3
    resilience.payment_breaker.opened_at = time.monotonic()
    resilience.reset_demo_state()
    assert resilience.payment_breaker.state == "closed"
    assert resilience.payment_breaker.failures == 0


def test_retry_repeats_temporary_failures_then_succeeds(monkeypatch):
    calls = 0
    original = resilience.charge_payment

    async def count_calls(mode):
        nonlocal calls
        calls += 1
        return await original(mode)

    monkeypatch.setattr(resilience, "charge_payment", count_calls)
    monkeypatch.setattr(asyncio, "sleep", immediate_sleep)
    monkeypatch.setattr(asyncio, "wait_for", inline_wait_for)
    assert run_inline(pay_with_resilience("flaky")) == "payment accepted"
    assert calls == 3


def test_demo_response_exposes_actual_retry_count(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", immediate_sleep)
    monkeypatch.setattr(asyncio, "wait_for", inline_wait_for)
    response = Response()
    run_inline(main.create_order(
        order_create(), response,
        idempotency_key="demo-flaky", payment_mode="flaky",
    ))
    assert response.headers["X-Demo-Payment-Attempts"] == "3"


def test_delivery_estimate_failure_degrades_without_failing_order(monkeypatch):
    monkeypatch.setattr(asyncio, "wait_for", inline_wait_for)
    order = run_inline(main.create_order(
        order_create(), Response(),
        idempotency_key="delivery-degraded", payment_mode="ok",
        delivery_available=False,
    ))
    assert order.status == OrderStatus.PAID
    assert order.delivery_estimate == "Срок доставки уточним после оформления"


def test_timeout_retries_then_raises_timeout(monkeypatch):
    attempts = 0

    async def timed_out(awaitable, timeout):
        nonlocal attempts
        attempts += 1
        awaitable.close()
        assert timeout == 0.5
        raise TimeoutError

    monkeypatch.setattr(asyncio, "sleep", immediate_sleep)
    monkeypatch.setattr(asyncio, "wait_for", timed_out)
    with pytest.raises(TimeoutError):
        run_inline(pay_with_resilience("timeout"))
    assert attempts == 3


def test_payment_decline_raises_without_retry(monkeypatch):
    calls = 0

    async def declined(mode):
        nonlocal calls
        calls += 1
        return await resilience._original_charge_payment(mode)

    monkeypatch.setattr(resilience, "_original_charge_payment", resilience.charge_payment, raising=False)
    monkeypatch.setattr(resilience, "charge_payment", declined)
    monkeypatch.setattr(asyncio, "wait_for", inline_wait_for)
    with pytest.raises(PaymentDeclinedError):
        run_inline(pay_with_resilience("declined"))
    assert calls == 1


def test_circuit_breaker_opens_and_blocks_calls(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", immediate_sleep)
    monkeypatch.setattr(asyncio, "wait_for", inline_wait_for)
    for _ in range(3):
        with pytest.raises(resilience.ServiceUnavailableError):
            run_inline(pay_with_resilience("unavailable"))
    assert resilience.payment_breaker.state == "open"
    with pytest.raises(CircuitOpenError):
        run_inline(pay_with_resilience("ok"))


def test_circuit_breaker_half_open_probe_closes_on_success(monkeypatch):
    breaker = CircuitBreaker(failure_limit=1, reset_after=0.01)
    breaker.failures = 1
    breaker.opened_at = time.monotonic() - 1
    assert breaker.state == "half_open"
    monkeypatch.setattr(asyncio, "wait_for", inline_wait_for)
    assert run_inline(breaker.call(lambda: resilience.charge_payment("ok"))) == "payment accepted"
    assert breaker.state == "closed"


def test_idempotent_create_returns_existing_order_without_second_payment(monkeypatch):
    calls = 0
    original = main.pay_with_resilience

    async def count_payments(mode, on_attempt=None):
        nonlocal calls
        calls += 1
        return await original(mode, on_attempt=on_attempt)

    monkeypatch.setattr(main, "pay_with_resilience", count_payments)
    monkeypatch.setattr(asyncio, "wait_for", inline_wait_for)
    data = order_create()
    first = run_inline(main.create_order(data, Response(), idempotency_key="api-repeat", payment_mode="ok"))
    replay_response = Response()
    second = run_inline(main.create_order(data, replay_response, idempotency_key="api-repeat", payment_mode="ok"))
    assert first == second
    assert calls == 1
    assert replay_response.headers["X-Demo-Idempotent-Replay"] == "true"
    assert replay_response.headers["X-Demo-Payment-Attempts"] == "0"


def test_same_idempotency_key_with_different_body_returns_409(monkeypatch):
    monkeypatch.setattr(asyncio, "wait_for", inline_wait_for)
    run_inline(main.create_order(order_create(), Response(), idempotency_key="api-conflict", payment_mode="ok"))
    with pytest.raises(HTTPException) as error:
        run_inline(main.create_order(
            order_create("Different address"),
            Response(),
            idempotency_key="api-conflict", payment_mode="ok",
        ))
    assert error.value.status_code == 409
