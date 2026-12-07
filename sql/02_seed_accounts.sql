-- Tham số :shard_id (0, 1, 2, 3) và :num_shards (4)
-- Ví dụ chạy cho shard-0: psql ... -v shard_id=0 -v num_shards=4 -f sql/02_seed_accounts.sql

INSERT INTO accounts (account_id, shard_id, balance, currency)
SELECT
    (g * :num_shards + :shard_id)::BIGINT AS account_id,
    :shard_id::SMALLINT AS shard_id,
    100000000.00::NUMERIC(18, 2) AS balance,
    'VND'::CHAR(3) AS currency
FROM generate_series(1, 50000) AS g
ON CONFLICT (account_id) DO NOTHING;

VACUUM ANALYZE accounts;
VACUUM ANALYZE transfers;
VACUUM ANALYZE ledger_entries;
