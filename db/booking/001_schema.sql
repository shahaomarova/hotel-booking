-- booking_db

CREATE TABLE hotels (
    id          BIGSERIAL PRIMARY KEY,
    name        TEXT        NOT NULL,
    city        TEXT        NOT NULL,
    stars       SMALLINT    NOT NULL CHECK (stars BETWEEN 1 AND 5),
    address     TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX hotels_city_idx ON hotels (city);

CREATE TABLE room_types (
    id                BIGSERIAL PRIMARY KEY,
    hotel_id          BIGINT   NOT NULL REFERENCES hotels (id),
    name              TEXT     NOT NULL,
    capacity          SMALLINT NOT NULL CHECK (capacity > 0),
    price_per_night   INTEGER  NOT NULL CHECK (price_per_night > 0),  -- в тенге
    total_rooms       INTEGER  NOT NULL CHECK (total_rooms >= 0),
    amenities         JSONB    NOT NULL DEFAULT '[]'::jsonb,
    UNIQUE (hotel_id, name)
);
CREATE INDEX room_types_hotel_idx ON room_types (hotel_id);

-- номера по ночам
CREATE TABLE room_inventory (
    hotel_id        BIGINT  NOT NULL,
    room_type_id    BIGINT  NOT NULL REFERENCES room_types (id),
    stay_date       DATE    NOT NULL,
    total_rooms     INTEGER NOT NULL,
    reserved_rooms  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (room_type_id, stay_date),
    -- защита от овербукинга
    CONSTRAINT no_overbooking CHECK (reserved_rooms >= 0 AND reserved_rooms <= total_rooms)
) PARTITION BY RANGE (stay_date);

CREATE TABLE room_inventory_default PARTITION OF room_inventory DEFAULT;

-- партиции по месяцам
DO $$
DECLARE
    m DATE;
BEGIN
    FOR i IN 0..6 LOOP
        m := date_trunc('month', CURRENT_DATE)::date + make_interval(months => i);
        EXECUTE format('CREATE TABLE room_inventory_%s PARTITION OF room_inventory FOR VALUES FROM (%L) TO (%L)',
                       to_char(m, 'YYYY_MM'), m, (m + INTERVAL '1 month')::date);
    END LOOP;
END $$;

CREATE TYPE reservation_status AS ENUM ('PENDING', 'CONFIRMED', 'CANCELLED', 'EXPIRED');

CREATE TABLE reservations (
    id               UUID        PRIMARY KEY,
    hotel_id         BIGINT      NOT NULL REFERENCES hotels (id),
    room_type_id     BIGINT      NOT NULL REFERENCES room_types (id),
    guest_name       TEXT        NOT NULL,
    guest_email      TEXT        NOT NULL,
    check_in         DATE        NOT NULL,
    check_out        DATE        NOT NULL,
    rooms            INTEGER     NOT NULL CHECK (rooms > 0),
    total_price      INTEGER     NOT NULL,
    status           reservation_status NOT NULL DEFAULT 'PENDING',
    status_reason    TEXT,
    idempotency_key  TEXT        NOT NULL UNIQUE,  -- защита от повторов
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at       TIMESTAMPTZ NOT NULL,
    CHECK (check_out > check_in)
);
CREATE INDEX reservations_email_idx   ON reservations (guest_email, created_at DESC);
-- для expirer
CREATE INDEX reservations_pending_idx ON reservations (expires_at) WHERE status = 'PENDING';

-- события для Kafka
CREATE TABLE outbox (
    id            BIGSERIAL PRIMARY KEY,
    topic         TEXT        NOT NULL,
    msg_key       TEXT        NOT NULL,
    payload       BYTEA       NOT NULL,  -- Avro
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
