import json
from datetime import datetime
from decimal import Decimal, InvalidOperation

FIELDS = {
    'customers': {'first_name':'string', 'last_name':'string', 'email':'string', 'phone':'string', 'created_at':'timestamp', 'updated_at':'timestamp'},
    'products': {'name':'string', 'category':'string', 'price':'decimal(12,2)', 'active':'boolean'},
    'orders': {'customer_id':'bigint', 'status':'string', 'total_amount':'decimal(14,2)', 'created_at':'timestamp'},
    'order_items': {'order_id':'bigint', 'product_id':'bigint', 'quantity':'int', 'unit_price':'decimal(12,2)'},
    'payments': {'order_id':'bigint', 'amount':'decimal(14,2)', 'status':'string', 'method':'string', 'created_at':'timestamp'},
    'shipments': {'order_id':'bigint', 'carrier':'string', 'status':'string', 'shipped_at':'timestamp', 'delivered_at':'timestamp'},
}
STATES = {'orders': {'PENDING', 'PAID', 'SHIPPED', 'DELIVERED', 'CANCELLED', 'RETURNED'}, 'payments': {'SUCCESS', 'FAILED'}, 'shipments': {'READY', 'SHIPPED', 'DELIVERED'}}


def integer(value, minimum=0, maximum=2**63 - 1):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError('integer outside contract')
    return value


def decode(topic, key, value):
    """Return entity, id, operation, WAL position, transaction order, payload, error."""
    try:
        entity = topic.split('.', 2)[-1] if topic.startswith('ecommerce.public.') else ''
        if entity not in FIELDS:
            raise ValueError('unknown topic')
        pk = integer(json.loads(key)['id'], 1)
        if value is None:
            return entity, pk, 't', None, None, None, None
        event = json.loads(value)
        op = event['op']
        source = event['source']
        if op not in ('c', 'r', 'u', 'd') or source['table'] != entity or source['schema'] != 'public':
            raise ValueError('invalid envelope')
        data = event['before' if op == 'd' else 'after']
        if integer(data['id'], 1) != pk:
            raise ValueError('key mismatch')
        lsn = integer((source.get('lsn') or 0) if op == 'r' else source['lsn'])
        seq = integer((event.get('transaction') or {}).get('total_order', 0))
        if op != 'd':
            for name, kind in FIELDS[entity].items():
                v = data[name]
                if v is None and name in ('phone', 'shipped_at', 'delivered_at'):
                    continue
                if kind in ('bigint', 'int'):
                    integer(v, 1, 2**31 - 1 if kind == 'int' else 2**63 - 1)
                elif kind.startswith('decimal'):
                    amount = Decimal(str(v))
                    precision = int(kind.split('(')[1].split(',')[0])
                    if not amount.is_finite() or not 0 < amount < 10**(precision-2) or amount.as_tuple().exponent < -2:
                        raise ValueError(name)
                elif kind == 'timestamp':
                    normalized = v[:-1] + '+00:00' if v.endswith('Z') else v
                    if datetime.fromisoformat(normalized).tzinfo is None:
                        raise ValueError(name)
                elif ((kind == 'boolean' and type(v) is not bool) or
                      (kind == 'string' and (not isinstance(v, str) or not v.strip()))):
                    raise ValueError(name)
            if entity in STATES and data['status'] not in STATES[entity]:
                raise ValueError('unknown status')
        return entity, pk, op, lsn, seq, json.dumps(data), None
    except (ValueError, KeyError, TypeError, AttributeError, InvalidOperation, OverflowError) as exc:
        return None, None, None, None, None, None, f'invalid CDC: {type(exc).__name__}: {str(exc)[:100]}'