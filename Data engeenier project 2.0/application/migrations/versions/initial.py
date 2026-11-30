from alembic import op

revision = '001'
down_revision = None


def upgrade():
    for name, fields in {
        'customers': '''first_name text NOT NULL, last_name text NOT NULL,
            email text UNIQUE NOT NULL, phone text, created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now()''',
        'products': '''name text NOT NULL, category text NOT NULL, price numeric(12,2) NOT NULL CHECK(price>0),
            active boolean NOT NULL DEFAULT true''',
        'orders': '''customer_id bigint NOT NULL REFERENCES customers, status text NOT NULL DEFAULT 'PENDING'
            CHECK(status IN ('PENDING','PAID','SHIPPED','DELIVERED','CANCELLED','RETURNED')),
            total_amount numeric(14,2) NOT NULL CHECK(total_amount>=0), created_at timestamptz NOT NULL DEFAULT now()''',
        'order_items': '''order_id bigint NOT NULL REFERENCES orders, product_id bigint NOT NULL REFERENCES products,
            quantity integer NOT NULL CHECK(quantity>0), unit_price numeric(12,2) NOT NULL CHECK(unit_price>0)''',
        'payments': '''order_id bigint NOT NULL REFERENCES orders, amount numeric(14,2) NOT NULL CHECK(amount>0),
            status text NOT NULL CHECK(status IN ('SUCCESS','FAILED')), method text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()''',
        'shipments': '''order_id bigint NOT NULL REFERENCES orders, carrier text NOT NULL,
            status text NOT NULL DEFAULT 'READY' CHECK(status IN ('READY','SHIPPED','DELIVERED')),
            shipped_at timestamptz, delivered_at timestamptz''',
    }.items():
        op.execute(f'CREATE TABLE {name} (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, {fields})')
        op.execute(f'ALTER TABLE {name} REPLICA IDENTITY FULL')
    op.execute("CREATE UNIQUE INDEX one_success ON payments(order_id) WHERE status='SUCCESS'")
    for table in ('payments', 'shipments', 'order_items'):
        op.execute(f'CREATE INDEX ON {table}(order_id)')


def downgrade():
    for name in ('shipments', 'payments', 'order_items', 'orders', 'products', 'customers'):
        op.execute(f'DROP TABLE {name}')