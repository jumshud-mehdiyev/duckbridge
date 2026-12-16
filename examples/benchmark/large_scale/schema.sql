CREATE TABLE organizations (org_id integer PRIMARY KEY, segment integer NOT NULL);
INSERT INTO organizations SELECT i, i % 8 FROM generate_series(1, 128) i;

CREATE TABLE recipients (recipient_id integer PRIMARY KEY, org_id integer NOT NULL);
INSERT INTO recipients SELECT i, 1 + i % 128 FROM generate_series(1, 50000) i;

CREATE TABLE channels (channel_id integer PRIMARY KEY, label text NOT NULL);
INSERT INTO channels VALUES (0, 'email'), (1, 'sms'), (2, 'push');

CREATE TABLE statuses (status_id integer PRIMARY KEY, label text NOT NULL);
INSERT INTO statuses VALUES (0, 'queued'), (1, 'sent'), (2, 'failed');

CREATE TABLE events (
    event_no bigint PRIMARY KEY,
    event_id uuid NOT NULL,
    business_id uuid NOT NULL,
    event_key text GENERATED ALWAYS AS (event_id::text) STORED,
    business_key text GENERATED ALWAYS AS (business_id::text) STORED,
    recipient_id integer NOT NULL,
    channel_id integer NOT NULL,
    status_id integer NOT NULL,
    event_day date NOT NULL,
    event_at timestamptz NOT NULL,
    changed_at timestamptz NOT NULL,
    amount numeric(14,2),
    payload text
);
