CREATE TABLE IF NOT EXISTS accounts (
    account_id      BIGINT PRIMARY KEY,
    shard_id        SMALLINT NOT NULL,
    balance         NUMERIC(18, 2) NOT NULL CHECK (balance >= 0),
    currency        CHAR(3) NOT NULL DEFAULT 'VND',
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS transfers (
    transfer_id     UUID NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    from_account_id BIGINT NOT NULL,
    to_account_id   BIGINT NOT NULL,
    amount          NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    tx_strategy     VARCHAR(16) NOT NULL,
    tx_state        VARCHAR(24) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (transfer_id, created_at),
    UNIQUE (idempotency_key, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE IF NOT EXISTS transfers_2026_11 PARTITION OF transfers
    FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS transfers_2026_12 PARTITION OF transfers
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS transfers_2027_01 PARTITION OF transfers
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id        BIGSERIAL NOT NULL,
    transfer_id     UUID NOT NULL,
    account_id      BIGINT NOT NULL,
    entry_type      VARCHAR(16) NOT NULL,
    amount          NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (entry_id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE IF NOT EXISTS ledger_entries_2026_11 PARTITION OF ledger_entries
    FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS ledger_entries_2026_12 PARTITION OF ledger_entries
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS ledger_entries_2027_01 PARTITION OF ledger_entries
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');

CREATE INDEX IF NOT EXISTS idx_ledger_account_time ON ledger_entries (account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_transfers_state_time ON transfers (tx_state, updated_at);
