CREATE TABLE products (
    id      BIGSERIAL PRIMARY KEY,
    sku     VARCHAR(50)    NOT NULL UNIQUE,
    name    VARCHAR(200)   NOT NULL,
    price   NUMERIC(12,2)  NOT NULL CHECK (price > 0),
    active  BOOLEAN        NOT NULL DEFAULT TRUE
);

CREATE TABLE sales (
    id            UUID PRIMARY KEY,               -- es el correlationId
    event_id      UUID           NOT NULL UNIQUE, -- clave de idempotencia
    store_id      VARCHAR(50)    NOT NULL,
    customer_id   VARCHAR(100)   NOT NULL,
    status        VARCHAR(20)    NOT NULL
                  CHECK (status IN ('PENDING','PROCESSED','REJECTED')),
    total         NUMERIC(14,2),                  -- lo calcula el procesador 2
    reject_reason VARCHAR(500),
    event_time    TIMESTAMPTZ    NOT NULL,
    created_at    TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX idx_sales_status ON sales(status);

CREATE TABLE sale_items (
    id          BIGSERIAL PRIMARY KEY,
    sale_id     UUID           NOT NULL REFERENCES sales(id),
    sku         VARCHAR(50)    NOT NULL,
    quantity    INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(12,2)  NOT NULL
);

CREATE TABLE outbox_events (
    id            UUID PRIMARY KEY,
    aggregate_id  UUID          NOT NULL,         -- la venta
    topic         VARCHAR(100)  NOT NULL,
    event_key     VARCHAR(100)  NOT NULL,
    payload       JSONB         NOT NULL,
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ                      -- NULL = aún no publicado
);

CREATE INDEX idx_outbox_pending ON outbox_events(created_at)
    WHERE published_at IS NULL;

INSERT INTO products (sku, name, price) VALUES
  ('SKU-100', 'Polera básica',  4990),
  ('SKU-200', 'Jeans clásico', 19990),
  ('SKU-300', 'Zapatillas',    39990);
