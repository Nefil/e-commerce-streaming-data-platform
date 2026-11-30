import json
import unittest

from streaming.contract import decode


class ContractTest(unittest.TestCase):
    def setUp(self):
        self.data = {'id': 42, 'customer_id': 9, 'status': 'PAID', 'total_amount': '12.30', 'created_at': '2025-01-02T03:04:05Z'}
        self.event = {'op': 'u', 'source': {'lsn': 11, 'table': 'orders', 'schema': 'public'}, 'transaction': {'total_order': 7}, 'after': self.data}

    def parse(self):
        return decode('ecommerce.public.orders', '{"id":42}', json.dumps(self.event))

    def test_update_and_additive_schema(self):
        self.data['coupon'] = 'future field'
        self.assertEqual(self.parse()[:5], ('orders', 42, 'u', 11, 7))
        self.assertIsNone(self.parse()[-1])

    def test_invalid_key_or_incomplete_source(self):
        self.data['id'] = 1
        self.assertIsNotNone(self.parse()[-1])
        self.data['id'] = 42
        del self.event['source']['lsn']
        self.assertIsNotNone(self.parse()[-1])

    def test_invalid_amount(self):
        for value in ('NaN', '-1', '1234567890123', '1.234', None):
            with self.subTest(value=value):
                self.data['total_amount'] = value
                self.assertIsNotNone(self.parse()[-1])

    def test_delete_uses_before(self):
        self.event.update(op='d', before=self.data, after=None)
        self.assertEqual(self.parse()[2], 'd')

    def test_snapshot_without_lsn(self):
        self.event.update(op='r', transaction=None)
        del self.event['source']['lsn']
        self.assertEqual(self.parse()[3:5], (0, 0))

    def test_tombstone_is_not_invalid_json(self):
        self.assertEqual(decode('ecommerce.public.orders', '{"id":42}', None)[2], 't')
        self.assertIsNotNone(decode('ecommerce.public.orders', '{"id":42}', '{')[-1])