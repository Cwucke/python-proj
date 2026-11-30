from contextlib import asynccontextmanager
import logging
from uuid import UUID, uuid4

from fastapi import FastAPI, Header, HTTPException, Query, Response, status
from fastapi.responses import FileResponse
from pathlib import Path

from models.order import Order, OrderCreate
from resilience import (
    CircuitOpenError,
    PaymentDeclinedError,
    ServiceUnavailableError,
    get_delivery_estimate,
    pay_with_resilience,
    payment_breaker,
    reset_demo_state,
)
from storage import find_idempotent, get_order as load_order, initialize_database
from storage import request_hash, save_order


@asynccontextmanager
async def lifespan(_: FastAPI):
    initialize_database()
    yield


app = FastAPI(title="Order Service", lifespan=lifespan)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
DEMO_PAGE = Path(__file__).parent / "static" / "index.html"


@app.get("/", tags=["service"])
async def root():
    return FileResponse(DEMO_PAGE)


@app.get("/health", tags=["service"])
async def check_health():
    return {"status": "ok", "payment_circuit": payment_breaker.state}


@app.post("/demo/reset", tags=["demo"])
async def reset_demo():
    reset_demo_state()
    return {"payment_circuit": payment_breaker.state, "message": "Demo state reset"}


@app.post("/orders", response_model=Order, status_code=status.HTTP_201_CREATED)
async def create_order(
    order_data: OrderCreate,
    response: Response,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1),
    payment_mode: str = Header(default="ok", alias="X-Demo-Payment-Mode"),
    delivery_available: bool = Query(default=True),
) -> Order:
    allowed_modes = {"ok", "flaky", "timeout", "unavailable", "declined"}
    if payment_mode not in allowed_modes:
        raise HTTPException(400, detail=f"Payment mode must be one of {sorted(allowed_modes)}")

    body_hash = request_hash(order_data.model_dump_json())
    previous = find_idempotent(idempotency_key)
    if previous:
        previous_hash, previous_order_id = previous
        if previous_hash != body_hash:
            raise HTTPException(409, detail="Idempotency-Key was already used with another request")
        existing = load_order(previous_order_id)
        if existing is not None:
            response.headers["X-Demo-Payment-Attempts"] = "0"
            response.headers["X-Demo-Idempotent-Replay"] = "true"
            response.headers["X-Demo-Circuit"] = payment_breaker.state
            return existing

    attempts: list[int] = []
    try:
        await pay_with_resilience(payment_mode, on_attempt=attempts.append)
    except PaymentDeclinedError as error:
        raise HTTPException(402, detail=str(error), headers={
            "X-Demo-Payment-Attempts": str(len(attempts)),
            "X-Demo-Circuit": payment_breaker.state,
        }) from error
    except (ServiceUnavailableError, TimeoutError, CircuitOpenError) as error:
        raise HTTPException(503, detail=str(error), headers={
            "X-Demo-Payment-Attempts": str(len(attempts)),
            "X-Demo-Circuit": payment_breaker.state,
        }) from error

    try:
        delivery_estimate = await get_delivery_estimate(delivery_available)
    except ServiceUnavailableError as error:
        delivery_estimate = "Срок доставки уточним после оформления"
        logging.getLogger(__name__).warning("delivery estimate degraded: %s", error)

    order = Order(
        id=uuid4(),
        products=order_data.products,
        address=order_data.address,
        delivery_estimate=delivery_estimate,
    )
    try:
        save_order(order, idempotency_key, body_hash)
    except Exception as error:
        # Не раскрываем детали SQLite клиенту.
        raise HTTPException(500, detail="Could not save order") from error
    response.headers["X-Demo-Payment-Attempts"] = str(len(attempts))
    response.headers["X-Demo-Idempotent-Replay"] = "false"
    response.headers["X-Demo-Circuit"] = payment_breaker.state
    return order


@app.get("/orders/{order_id}", response_model=Order)
async def get_order(order_id: UUID) -> Order:
    order = load_order(str(order_id))
    if order is None:
        raise HTTPException(status_code=404, detail="Order not found")
    return order
