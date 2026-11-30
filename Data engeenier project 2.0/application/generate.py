import argparse
import json
import random
from urllib.request import Request, urlopen
from uuid import uuid4


def request(path, data=None, method='POST', base='http://api:8000'):
    body = json.dumps(data).encode() if data is not None else None
    with urlopen(Request(base + path, data=body, method=method, headers={'Content-Type': 'application/json'}), timeout=30) as response:
        return json.load(response)


def generate(count):
    rng = random.Random(42)
    customers = [request('/customers', {'first_name': 'Jan', 'last_name': 'Testowy', 'email': f'{uuid4().hex}@example.org'})['id'] for _ in range(10)]
    products = [request('/products', {'name': f'Produkt {i}', 'category': 'demo', 'price': f'{i+1}.99'})['id'] for i in range(20)]
    for i in range(count):
        oid = request('/orders', {'customer_id': rng.choice(customers), 'items': [{'product_id': rng.choice(products), 'quantity': rng.randint(1, 4)}]})['id']
        payment = {'order_id': oid, 'method': 'CARD'}
        if i % 5 == 0:
            request('/payments', payment | {'status': 'FAILED'})
        if i % 10 == 0:
            request(f'/orders/{oid}?status=CANCELLED', method='PATCH')
            continue
        request('/payments', payment | {'status': 'SUCCESS'})
        sid = request('/shipments', {'order_id': oid, 'carrier': 'Demo'})['id']
        for state in ('SHIPPED', 'DELIVERED'):
            request(f'/shipments/{sid}?status={state}', method='PATCH')
        if i % 17 == 0:
            request(f'/orders/{oid}?status=RETURNED', method='PATCH')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--orders', type=int, default=1000)
    generate(parser.parse_args().orders)