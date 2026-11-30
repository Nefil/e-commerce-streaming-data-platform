"""Run against a disposable Compose stack. Writes a deliberately invalid message."""
import json
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from application.generate import request  # noqa: E402


def compose(*args, stdin=None):
    return subprocess.run(['docker', 'compose', *args], cwd=ROOT, input=stdin, text=True, capture_output=True, check=True, timeout=120).stdout.strip()


def sql(query):
    return compose('exec', '-T', 'trino', 'trino', '--output-format', 'TSV', '--execute', query)


def eventually(probe, expected, seconds=480):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            actual = probe()
            if actual == expected:
                return
        except (OSError, subprocess.SubprocessError) as exc:
            actual = getattr(exc, 'stderr', None) or str(exc)
        time.sleep(4)
    raise AssertionError(f'expected {expected!r}, last result {actual!r}')


def api(path, data=None, method='POST'):
    return request(path, data, method, base='http://127.0.0.1:8000')


def main():
    eventually(lambda: api('/health', method='GET')['healthy'], True)
    cid = api('/customers', {'first_name': 'CDC', 'last_name': 'Test', 'email': f'{uuid4().hex}@example.org'})['id']
    pid = api('/products', {'name': 'Test E2E', 'category': 'demo', 'price': '19.99'})['id']
    oid = api('/orders', {'customer_id': cid, 'items': [{'product_id': pid, 'quantity': 2}]})['id']
    facts = f'FROM lake.gold.fact_orders WHERE order_id={oid}'
    eventually(lambda: sql(f'SELECT order_status {facts}'), 'PENDING')
    compose('stop', 'spark')
    try:
        api('/products/' + str(pid), {'name': 'Test E2E', 'category': 'demo', 'price': '99.00'}, 'PATCH')
        for status in ('FAILED', 'SUCCESS'):
            api('/payments', {'order_id': oid, 'method': 'CARD', 'status': status})
    finally:
        compose('start', 'spark')
    def sales():
        return sql(f'SELECT count(*),sum(total_amount) {facts} AND counted_sale')

    eventually(sales, '1\t39.98')
    eventually(lambda: sql(f'SELECT count(*) FROM lake.gold.fact_payments WHERE order_id={oid}'), '2')
    topic = 'ecommerce.public.orders'
    rows = f"FROM lake.bronze.events WHERE topic='{topic}' AND json_extract_scalar(key,'$.id')='{oid}'"
    old = sql(f"SELECT value {rows} AND json_extract_scalar(value,'$.after.status')='PENDING' LIMIT 1")
    paid = sql(f"SELECT value {rows} AND json_extract_scalar(value,'$.after.status')='PAID' LIMIT 1")
    count = int(sql(f'SELECT count(*) {rows}'))
    key = json.dumps({'id': oid}, separators=(',', ':'))
    marker = 'bad-' + uuid4().hex
    updated = json.loads(paid)
    updated['after']['optional_future_field'] = 1
    messages = [paid, json.dumps(updated), old, marker]
    compose('exec', '-T', 'kafka', 'kafka-console-producer', '--bootstrap-server', 'kafka:9092', '--topic', topic, '--property', 'parse.key=true', '--property', 'key.separator=|', stdin=''.join(f'{key}|{v}\n' for v in messages))
    eventually(lambda: sql(f'SELECT count(*) {rows}'), str(count + len(messages)))
    eventually(lambda: sql(f"SELECT count(*) FROM lake.bronze.dlq WHERE value='{marker}'"), '1')
    eventually(sales, '1\t39.98')
    assert sql(f'SELECT order_status {facts}') == 'PAID'
    print('OK: WAL → Kafka → Iceberg → Trino, restart, duplicate, stale update, additive schema, DLQ')


if __name__ == '__main__':
    main()