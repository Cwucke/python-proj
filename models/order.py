from enum import Enum
from uuid import UUID

from pydantic import BaseModel, Field


class OrderStatus(str, Enum):
    PAID = "paid"


class OrderItem(BaseModel):
    product_id: str
    quantity: int = Field(gt=0)


class OrderCreate(BaseModel):
    products: list[OrderItem]
    address: str = Field(min_length=1)


class Order(OrderCreate):
    id: UUID
    status: OrderStatus = OrderStatus.PAID
    delivery_estimate: str = "Срок доставки уточним после оформления"
