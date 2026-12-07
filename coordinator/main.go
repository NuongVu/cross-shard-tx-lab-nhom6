package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TransferRequest struct {
	TransferID     string  `json:"transfer_id"`
	IdempotencyKey string  `json:"idempotency_key"`
	FromAccountID  int64   `json:"from_account_id"`
	ToAccountID    int64   `json:"to_account_id"`
	Amount         float64 `json:"amount"`
	Strategy       string  `json:"strategy"` // "2PC" | "SAGA"
}

type TransferResponse struct {
	TransferID string `json:"transfer_id"`
	Mode       string `json:"mode"`
	State      string `json:"state"`
	Message    string `json:"message,omitempty"`
}

type Coordinator struct {
	shards []*pgxpool.Pool
	n      int
}

func (c *Coordinator) shardIdx(accID int64) int {
	idx := int(accID % int64(c.n))
	if idx < 0 {
		idx += c.n
	}
	return idx
}

func (c *Coordinator) handleTransfer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req TransferRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.Amount <= 0 || req.FromAccountID == req.ToAccountID {
		http.Error(w, "invalid transfer parameters", http.StatusBadRequest)
		return
	}
	if req.Strategy == "" {
		req.Strategy = "SAGA"
	}

	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()

	srcIdx := c.shardIdx(req.FromAccountID)
	dstIdx := c.shardIdx(req.ToAccountID)

	var resp TransferResponse
	var err error

	if srcIdx == dstIdx {
		resp, err = c.execSameShard(ctx, srcIdx, req)
	} else if strings.ToUpper(req.Strategy) == "2PC" {
		resp, err = c.exec2PC(ctx, srcIdx, dstIdx, req)
	} else {
		resp, err = c.execSaga(ctx, srcIdx, dstIdx, req)
	}

	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(TransferResponse{
			TransferID: req.TransferID,
			Mode:       resp.Mode,
			State:      "FAILED",
			Message:    err.Error(),
		})
		return
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (c *Coordinator) execSameShard(ctx context.Context, idx int, req TransferRequest) (TransferResponse, error) {
	pool := c.shards[idx]
	tx, err := pool.Begin(ctx)
	if err != nil {
		return TransferResponse{Mode: "SAME_SHARD"}, err
	}
	defer tx.Rollback(ctx)

	var fromBal float64
	err = tx.QueryRow(ctx,
		`SELECT balance FROM accounts WHERE account_id = $1 FOR UPDATE`,
		req.FromAccountID,
	).Scan(&fromBal)
	if err != nil {
		return TransferResponse{Mode: "SAME_SHARD"}, err
	}
	if fromBal < req.Amount {
		return TransferResponse{Mode: "SAME_SHARD"}, errors.New("insufficient balance")
	}

	_, err = tx.Exec(ctx, `UPDATE accounts SET balance = balance - $1, updated_at = NOW() WHERE account_id = $2`, req.Amount, req.FromAccountID)
	if err != nil {
		return TransferResponse{Mode: "SAME_SHARD"}, err
	}
	_, err = tx.Exec(ctx, `UPDATE accounts SET balance = balance + $1, updated_at = NOW() WHERE account_id = $2`, req.Amount, req.ToAccountID)
	if err != nil {
		return TransferResponse{Mode: "SAME_SHARD"}, err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO transfers (transfer_id, idempotency_key, from_account_id, to_account_id, amount, tx_strategy, tx_state)
		VALUES ($1, $2, $3, $4, $5, 'SAME_SHARD', 'COMPLETED')`,
		req.TransferID, req.IdempotencyKey, req.FromAccountID, req.ToAccountID, req.Amount,
	)
	if err != nil {
		return TransferResponse{Mode: "SAME_SHARD"}, err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount)
		VALUES ($1, $2, 'DEBIT', $3), ($1, $4, 'CREDIT', $3)`,
		req.TransferID, req.FromAccountID, req.Amount, req.ToAccountID,
	)
	if err != nil {
		return TransferResponse{Mode: "SAME_SHARD"}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return TransferResponse{Mode: "SAME_SHARD"}, err
	}
	return TransferResponse{TransferID: req.TransferID, Mode: "SAME_SHARD", State: "COMPLETED"}, nil
}

func (c *Coordinator) exec2PC(ctx context.Context, srcIdx, dstIdx int, req TransferRequest) (TransferResponse, error) {
	gidSrc := fmt.Sprintf("gid_%s_s%d", req.TransferID, srcIdx)
	gidDst := fmt.Sprintf("gid_%s_s%d", req.TransferID, dstIdx)

	txSrc, err := c.shards[srcIdx].Begin(ctx)
	if err != nil {
		return TransferResponse{Mode: "2PC"}, err
	}
	var bal float64
	if err := txSrc.QueryRow(ctx, `SELECT balance FROM accounts WHERE account_id = $1 FOR UPDATE`, req.FromAccountID).Scan(&bal); err != nil {
		_ = txSrc.Rollback(ctx)
		return TransferResponse{Mode: "2PC"}, err
	}
	if bal < req.Amount {
		_ = txSrc.Rollback(ctx)
		return TransferResponse{Mode: "2PC"}, errors.New("insufficient balance")
	}
	if _, err := txSrc.Exec(ctx, `UPDATE accounts SET balance = balance - $1, updated_at = NOW() WHERE account_id = $2`, req.Amount, req.FromAccountID); err != nil {
		_ = txSrc.Rollback(ctx)
		return TransferResponse{Mode: "2PC"}, err
	}
	if _, err := txSrc.Exec(ctx, `INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount) VALUES ($1, $2, 'DEBIT', $3)`, req.TransferID, req.FromAccountID, req.Amount); err != nil {
		_ = txSrc.Rollback(ctx)
		return TransferResponse{Mode: "2PC"}, err
	}
	if _, err := txSrc.Exec(ctx, fmt.Sprintf(`PREPARE TRANSACTION '%s'`, gidSrc)); err != nil {
		_ = txSrc.Rollback(ctx)
		return TransferResponse{Mode: "2PC"}, err
	}

	txDst, err := c.shards[dstIdx].Begin(ctx)
	if err != nil {
		_, _ = c.shards[srcIdx].Exec(ctx, fmt.Sprintf(`ROLLBACK PREPARED '%s'`, gidSrc))
		return TransferResponse{Mode: "2PC"}, err
	}
	if _, err := txDst.Exec(ctx, `UPDATE accounts SET balance = balance + $1, updated_at = NOW() WHERE account_id = $2`, req.Amount, req.ToAccountID); err != nil {
		_ = txDst.Rollback(ctx)
		_, _ = c.shards[srcIdx].Exec(ctx, fmt.Sprintf(`ROLLBACK PREPARED '%s'`, gidSrc))
		return TransferResponse{Mode: "2PC"}, err
	}
	if _, err := txDst.Exec(ctx, `INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount) VALUES ($1, $2, 'CREDIT', $3)`, req.TransferID, req.ToAccountID, req.Amount); err != nil {
		_ = txDst.Rollback(ctx)
		_, _ = c.shards[srcIdx].Exec(ctx, fmt.Sprintf(`ROLLBACK PREPARED '%s'`, gidSrc))
		return TransferResponse{Mode: "2PC"}, err
	}
	if _, err := txDst.Exec(ctx, fmt.Sprintf(`PREPARE TRANSACTION '%s'`, gidDst)); err != nil {
		_ = txDst.Rollback(ctx)
		_, _ = c.shards[srcIdx].Exec(ctx, fmt.Sprintf(`ROLLBACK PREPARED '%s'`, gidSrc))
		return TransferResponse{Mode: "2PC"}, err
	}

	if _, err := c.shards[srcIdx].Exec(ctx, fmt.Sprintf(`COMMIT PREPARED '%s'`, gidSrc)); err != nil {
		return TransferResponse{Mode: "2PC"}, err
	}
	if _, err := c.shards[dstIdx].Exec(ctx, fmt.Sprintf(`COMMIT PREPARED '%s'`, gidDst)); err != nil {
		return TransferResponse{Mode: "2PC"}, err
	}

	_, _ = c.shards[srcIdx].Exec(ctx, `
		INSERT INTO transfers (transfer_id, idempotency_key, from_account_id, to_account_id, amount, tx_strategy, tx_state)
		VALUES ($1, $2, $3, $4, $5, '2PC', 'COMPLETED')`,
		req.TransferID, req.IdempotencyKey, req.FromAccountID, req.ToAccountID, req.Amount,
	)
	return TransferResponse{TransferID: req.TransferID, Mode: "2PC", State: "COMPLETED"}, nil
}

func (c *Coordinator) execSaga(ctx context.Context, srcIdx, dstIdx int, req TransferRequest) (TransferResponse, error) {
	txSrc, err := c.shards[srcIdx].BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return TransferResponse{Mode: "SAGA"}, err
	}
	defer txSrc.Rollback(ctx)

	var bal float64
	if err := txSrc.QueryRow(ctx, `SELECT balance FROM accounts WHERE account_id = $1 FOR UPDATE`, req.FromAccountID).Scan(&bal); err != nil {
		return TransferResponse{Mode: "SAGA"}, err
	}
	if bal < req.Amount {
		return TransferResponse{Mode: "SAGA"}, errors.New("insufficient balance")
	}
	if _, err := txSrc.Exec(ctx, `UPDATE accounts SET balance = balance - $1, updated_at = NOW() WHERE account_id = $2`, req.Amount, req.FromAccountID); err != nil {
		return TransferResponse{Mode: "SAGA"}, err
	}
	if _, err := txSrc.Exec(ctx, `
		INSERT INTO transfers (transfer_id, idempotency_key, from_account_id, to_account_id, amount, tx_strategy, tx_state)
		VALUES ($1, $2, $3, $4, $5, 'SAGA', 'DEBITED')`,
		req.TransferID, req.IdempotencyKey, req.FromAccountID, req.ToAccountID, req.Amount,
	); err != nil {
		return TransferResponse{Mode: "SAGA"}, err
	}
	if _, err := txSrc.Exec(ctx, `INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount) VALUES ($1, $2, 'DEBIT', $3)`, req.TransferID, req.FromAccountID, req.Amount); err != nil {
		return TransferResponse{Mode: "SAGA"}, err
	}
	if err := txSrc.Commit(ctx); err != nil {
		return TransferResponse{Mode: "SAGA"}, err
	}

	// Ghi có trên shard đích có retry chống trùng bằng idempotency_key
	var creditErr error
	for attempt := 1; attempt <= 3; attempt++ {
		txDst, err := c.shards[dstIdx].Begin(ctx)
		if err != nil {
			creditErr = err
			time.Sleep(time.Duration(attempt*25) * time.Millisecond)
			continue
		}
		var exists bool
		_ = txDst.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM ledger_entries WHERE transfer_id = $1::uuid AND entry_type = 'CREDIT')`, req.TransferID).Scan(&exists)
		if !exists {
			if _, err := txDst.Exec(ctx, `UPDATE accounts SET balance = balance + $1, updated_at = NOW() WHERE account_id = $2`, req.Amount, req.ToAccountID); err != nil {
				_ = txDst.Rollback(ctx)
				creditErr = err
				time.Sleep(time.Duration(attempt*25) * time.Millisecond)
				continue
			}
			if _, err := txDst.Exec(ctx, `INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount) VALUES ($1, $2, 'CREDIT', $3)`, req.TransferID, req.ToAccountID, req.Amount); err != nil {
				_ = txDst.Rollback(ctx)
				creditErr = err
				time.Sleep(time.Duration(attempt*25) * time.Millisecond)
				continue
			}
		}
		if err := txDst.Commit(ctx); err != nil {
			creditErr = err
			time.Sleep(time.Duration(attempt*25) * time.Millisecond)
			continue
		}
		creditErr = nil
		break
	}

	if creditErr == nil {
		_, _ = c.shards[srcIdx].Exec(ctx, `UPDATE transfers SET tx_state = 'COMPLETED', updated_at = NOW() WHERE transfer_id = $1::uuid`, req.TransferID)
		return TransferResponse{TransferID: req.TransferID, Mode: "SAGA", State: "COMPLETED"}, nil
	}

	// Bù trừ hoàn tiền trên shard nguồn
	_, _ = c.shards[srcIdx].Exec(ctx, `UPDATE transfers SET tx_state = 'COMPENSATING', updated_at = NOW() WHERE transfer_id = $1::uuid`, req.TransferID)
	txComp, err := c.shards[srcIdx].Begin(ctx)
	if err == nil {
		_, _ = txComp.Exec(ctx, `UPDATE accounts SET balance = balance + $1, updated_at = NOW() WHERE account_id = $2`, req.Amount, req.FromAccountID)
		_, _ = txComp.Exec(ctx, `INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount) VALUES ($1, $2, 'COMP_CREDIT', $3)`, req.TransferID, req.FromAccountID, req.Amount)
		_ = txComp.Commit(ctx)
	}
	_, _ = c.shards[srcIdx].Exec(ctx, `UPDATE transfers SET tx_state = 'COMPENSATED', updated_at = NOW() WHERE transfer_id = $1::uuid`, req.TransferID)
	return TransferResponse{TransferID: req.TransferID, Mode: "SAGA", State: "COMPENSATED"}, creditErr
}

func main() {
	dsnEnv := os.Getenv("SHARD_DSNS")
	if dsnEnv == "" {
		log.Fatal("SHARD_DSNS is required")
	}
	dsns := strings.Split(dsnEnv, ",")
	ctx := context.Background()

	pools := make([]*pgxpool.Pool, 0, len(dsns))
	for _, dsn := range dsns {
		pool, err := pgxpool.New(ctx, strings.TrimSpace(dsn))
		if err != nil {
			log.Fatalf("connect shard failed: %v", err)
		}
		pools = append(pools, pool)
	}

	coord := &Coordinator{shards: pools, n: len(pools)}
	http.HandleFunc("/api/v1/transfers", coord.handleTransfer)
	http.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	log.Println("Coordinator listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
