import os
from decimal import Decimal
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, HTTPException, Response
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError

app = FastAPI(title='Sklep demonstracyjny')
engine = create_engine(os.environ['DATABASE_URL'], pool_pre_ping=True)
Name = Annotated[str, Field(min_length=1, max_length=150)]
Money = Annotated[Decimal, Field(gt=0, decimal_places=2, max_digits=12)]


def transaction():
    try:
        with engine.begin() as conn:
            yield conn
    except IntegrityError as exc:
        raise HTTPException(409, 'Konflikt danych sklepu') from exc


db = Depends(transaction)


class Customer(BaseModel):
    first_name: Name
    last_name: Name
    email: EmailStr
    phone: str | None = None


class Product(BaseModel):
    name: Name
    category: Name
    price: Money


class Item(BaseModel):
    product_id: int
    quantity: int = Field(gt=0, le=1000)


class Order(BaseModel):
    customer_id: int
    items: list[Item] = Field(min_length=1, max_length=100)


class Payment(BaseModel):
    order_id: int
    status: Literal['SUCCESS', 'FAILED']
    method: Name


class Shipment(BaseModel):
    order_id: int
    carrier: Name


def row(conn, sql, **params):
    result = conn.execute(text(sql), params).mappings().one_or_none()
    if result is None:
        raise HTTPException(404, 'Nie znaleziono rekordu')
    return dict(result)


def locked_order(conn, order_id, *allowed):
    order = row(conn, 'SELECT * FROM orders WHERE id=:id FOR UPDATE', id=order_id)
    if order['status'] not in allowed:
        raise HTTPException(409, 'Niedozwolona zmiana stanu zamówienia')
    return order


@app.get('/health')
def health(conn=db):
    return row(conn, 'SELECT true AS healthy')


@app.post('/customers', status_code=201)
def customer(data: Customer, conn=db):
    return row(conn, 'INSERT INTO customers(first_name,last_name,email,phone) VALUES (:first_name,:last_name,:email,:phone) RETURNING *', **(data.model_dump() | {'email': data.email.lower()}))


@app.patch('/customers/{id}')
def update_customer(id: int, data: Customer, conn=db):
    return row(conn, 'UPDATE customers SET first_name=:first_name,last_name=:last_name,email=:email,phone=:phone,updated_at=now() WHERE id=:id RETURNING *', id=id, **(data.model_dump() | {'email': data.email.lower()}))


@app.post('/products', status_code=201)
def product(data: Product, conn=db):
    return row(conn, 'INSERT INTO products(name,category,price) VALUES (:name,:category,:price) RETURNING *', **data.model_dump())


@app.patch('/products/{id}')
def update_product(id: int, data: Product, conn=db):
    return row(conn, 'UPDATE products SET name=:name,category=:category,price=:price WHERE id=:id RETURNING *', id=id, **data.model_dump())


@app.delete('/products/{id}', status_code=204)
def retire(id: int, conn=db):
    row(conn, 'UPDATE products SET active=false WHERE id=:id RETURNING id', id=id)
    return Response(status_code=204)


@app.get('/products')
def products(conn=db):
    return list(conn.execute(text('SELECT * FROM products WHERE active ORDER BY id DESC LIMIT 100')).mappings())


@app.post('/orders', status_code=201)
def order(data: Order, conn=db):
    items = []
    for item in data.items:
        price = row(conn, 'SELECT price FROM products WHERE id=:id AND active FOR SHARE', id=item.product_id)['price']
        items.append(item.model_dump() | {'unit_price': price})
    total = sum(i['quantity'] * i['unit_price'] for i in items)
    result = row(conn, 'INSERT INTO orders(customer_id,total_amount) VALUES (:cid,:total) RETURNING *', cid=data.customer_id, total=total)
    conn.execute(text('INSERT INTO order_items(order_id,product_id,quantity,unit_price) VALUES (:oid,:product_id,:quantity,:unit_price)'), [i | {'oid': result['id']} for i in items])
    return result


@app.get('/orders')
def orders(conn=db):
    return list(conn.execute(text('SELECT * FROM orders ORDER BY id DESC LIMIT 100')).mappings())


@app.patch('/orders/{id}')
def change_order(id: int, status: Literal['CANCELLED', 'RETURNED'], conn=db):
    locked_order(conn, id, 'PENDING' if status == 'CANCELLED' else 'DELIVERED')
    return row(conn, 'UPDATE orders SET status=:status WHERE id=:id RETURNING *', status=status, id=id)


@app.post('/payments', status_code=201)
def pay(data: Payment, conn=db):
    order = locked_order(conn, data.order_id, 'PENDING')
    if data.status == 'SUCCESS':
        conn.execute(text("UPDATE orders SET status='PAID' WHERE id=:id"), {'id': data.order_id})
    return row(conn, 'INSERT INTO payments(order_id,amount,status,method) VALUES (:order_id,:amount,:status,:method) RETURNING *', amount=order['total_amount'], **data.model_dump())


@app.post('/shipments', status_code=201)
def shipment(data: Shipment, conn=db):
    locked_order(conn, data.order_id, 'PAID')
    return row(conn, 'INSERT INTO shipments(order_id,carrier) VALUES (:order_id,:carrier) RETURNING *', **data.model_dump())


@app.patch('/shipments/{id}')
def ship(id: int, status: Literal['SHIPPED', 'DELIVERED'], conn=db):
    oid = row(conn, 'SELECT order_id FROM shipments WHERE id=:id', id=id)['order_id']
    locked_order(conn, oid, 'PAID', 'SHIPPED')
    previous, column = ('READY', 'shipped_at') if status == 'SHIPPED' else ('SHIPPED', 'delivered_at')
    result = conn.execute(text(f'UPDATE shipments SET status=:status,{column}=now() WHERE id=:id AND status=:previous RETURNING *'), {'id': id, 'status': status, 'previous': previous}).mappings().one_or_none()
    if not result:
        raise HTTPException(409, 'Niedozwolona zmiana stanu przesyłki')
    conn.execute(text("UPDATE orders SET status=CASE WHEN NOT EXISTS (SELECT 1 FROM shipments WHERE order_id=:id AND status<>'DELIVERED') THEN 'DELIVERED' ELSE 'SHIPPED' END WHERE id=:id"), {'id': oid})
    return dict(result)