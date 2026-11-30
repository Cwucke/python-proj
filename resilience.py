import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import TypeVar

T = TypeVar("T")
logger = logging.getLogger(__name__)


class ServiceUnavailableError(Exception):
    pass


class PaymentDeclinedError(Exception):
    pass


class CircuitOpenError(Exception):
    pass


class CircuitBreaker:
    def __init__(self, failure_limit: int = 3, reset_after: float = 10.0):
        self.failure_limit = failure_limit
        self.reset_after = reset_after
        self.failures = 0
        self.opened_at: float | None = None

    def reset(self) -> None:
        self.failures = 0
        self.opened_at = None

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        if time.monotonic() - self.opened_at >= self.reset_after:
            return "half_open"
        return "open"

    async def call(self, operation: Callable[[], Awaitable[T]]) -> T:
        if self.state == "open":
            raise CircuitOpenError("Payment circuit is open")
        try:
            result = await operation()
        except (ServiceUnavailableError, TimeoutError):
            self.failures += 1
            if self.failures >= self.failure_limit or self.opened_at is not None:
                self.opened_at = time.monotonic()
            raise
        self.failures = 0
        self.opened_at = None
        return result


payment_breaker = CircuitBreaker()
_flaky_failures_left = 0


def reset_demo_state() -> None:
    global _flaky_failures_left
    _flaky_failures_left = 0
    payment_breaker.reset()


async def get_delivery_estimate(available: bool) -> str:
    """Fake optional delivery-ETA service used to demonstrate degradation."""
    if not available:
        raise ServiceUnavailableError("Delivery estimate service is unavailable")
    return "Обычно 1–2 дня"


async def charge_payment(mode: str) -> str:
    """Fake payment gateway; mode is provided by a demo request header."""
    global _flaky_failures_left
    if mode == "declined":
        raise PaymentDeclinedError("Payment was declined")
    if mode == "unavailable":
        raise ServiceUnavailableError("Payment service is unavailable")
    if mode == "timeout":
        await asyncio.sleep(2)
    if mode == "flaky" and _flaky_failures_left > 0:
        _flaky_failures_left -= 1
        raise ServiceUnavailableError("Temporary payment failure")
    return "payment accepted"


async def pay_with_resilience(mode: str, on_attempt: Callable[[int], None] | None = None) -> str:
    global _flaky_failures_left
    if mode == "flaky":
        _flaky_failures_left = 2

    async def attempt() -> str:
        last_error: Exception | None = None
        for number in range(3):
            attempt_number = number + 1
            if on_attempt is not None:
                on_attempt(attempt_number)
            logger.info("payment attempt=%s mode=%s", attempt_number, mode)
            try:
                return await asyncio.wait_for(charge_payment(mode), timeout=0.5)
            except PaymentDeclinedError:
                raise
            except (ServiceUnavailableError, TimeoutError) as error:
                last_error = error
                logger.warning("payment attempt=%s failed: %s", attempt_number, error)
                if number < 2:
                    await asyncio.sleep(0.1 * (number + 1))
        assert last_error is not None
        raise last_error

    return await payment_breaker.call(attempt)


