-- payment_db

CREATE TYPE payment_status AS ENUM ('SUCCEEDED', 'FAILED', 'REFUNDED');

CREATE TABLE payments (
    id               UUID PRIMARY KEY,
    reservation_id   UUID        NOT NULL UNIQUE,  -- один платёж
    hotel_id         BIGINT      NOT NULL,
    amount           INTEGER     NOT NULL,
    status           payment_status NOT NULL,
    failure_reason   TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    refunded_at      TIMESTAMPTZ
);
CREATE INDEX payments_created_idx ON payments (created_at DESC);

-- события для Kafka
CREATE TABLE outbox (
    id            BIGSERIAL PRIMARY KEY,
    topic         TEXT        NOT NULL,
    msg_key       TEXT        NOT NULL,
    payload       BYTEA       NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
