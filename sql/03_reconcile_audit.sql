-- 1. Kiểm tra giao dịch kẹt trạng thái trung gian quá 2 phút
SELECT transfer_id, from_account_id, to_account_id, amount, tx_strategy, tx_state, updated_at
FROM transfers
WHERE tx_state IN ('INITIATED', 'DEBITED', 'COMPENSATING')
  AND updated_at < NOW() - INTERVAL '2 minutes';

-- 2. Kiểm tra chênh lệch số dư tài khoản và biến động sổ cái
SELECT a.account_id,
       a.balance AS current_balance,
       COALESCE(SUM(
           CASE l.entry_type
               WHEN 'CREDIT'      THEN  l.amount
               WHEN 'COMP_CREDIT' THEN  l.amount
               WHEN 'DEBIT'       THEN -l.amount
               ELSE 0
           END
       ), 0) AS ledger_delta
FROM accounts a
LEFT JOIN ledger_entries l ON a.account_id = l.account_id
GROUP BY a.account_id, a.balance
HAVING a.balance <> 100000000.00 + COALESCE(SUM(
           CASE l.entry_type
               WHEN 'CREDIT'      THEN  l.amount
               WHEN 'COMP_CREDIT' THEN  l.amount
               WHEN 'DEBIT'       THEN -l.amount
               ELSE 0
           END
       ), 0);
