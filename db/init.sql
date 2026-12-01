-- Drill schema and two accounts.
--
-- The two roles model "old account" and "new account" pointing at the same
-- order database.  The application connects directly as one of these roles;
-- `current_user` inside a transaction therefore proves which account a given
-- inbound request really used.

CREATE TABLE IF NOT EXISTS orders (
    id            bigserial PRIMARY KEY,
    order_no      text        NOT NULL UNIQUE,
    account_label text        NOT NULL,
    db_user       text        NOT NULL,
    note          text        NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now()
);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'order_old') THEN
        CREATE ROLE order_old LOGIN PASSWORD 'oldpass';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'order_new') THEN
        CREATE ROLE order_new LOGIN PASSWORD 'newpass';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE orders TO order_old, order_new;
GRANT USAGE ON SCHEMA public TO order_old, order_new;
GRANT SELECT, INSERT, DELETE, TRUNCATE ON orders TO order_old, order_new;
GRANT USAGE, SELECT ON SEQUENCE orders_id_seq TO order_old, order_new;
