package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"github.com/bane-labs/bridge-indexer-backend/internal/config"
	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/indexer"
	"github.com/bane-labs/bridge-indexer-backend/internal/monitor"
	"github.com/bane-labs/bridge-indexer-backend/pkg/n3"
)

// n3VerifyWorker is the opt-in N3 verification (#46) inside the server: it
// shares the server's database, so it runs while the API serves requests.
type n3VerifyWorker struct {
	client   *n3.Client
	verifier *indexer.N3Verifier
}

// buildN3VerifyWorker connects to N3_VERIFY_RPC_ENDPOINT. A failure is
// logged and leaves the server running without the worker.
func buildN3VerifyWorker(ctx context.Context, cfg *config.Config, store *datastore.Store, opStore *datastore.OperationStore, logger *slog.Logger) *n3VerifyWorker {
	if !cfg.N3VerifyEnabled {
		return nil
	}
	endpoints := []string{cfg.N3VerifyRPCEndpoint}
	client, err := n3.NewClient(ctx, endpoints, cfg.N3VerifyConcurrency, logger, cfg.N3RPCCallInterval)
	if err != nil {
		logger.Error("N3 verification disabled: endpoint unavailable", "error", err)
		return nil
	}
	n3Contracts, _ := bridgeContracts(cfg)
	rec, err := indexer.NewN3Recoverer(client, store, opStore, n3Contracts[0], n3Contracts[1], cfg.N3VerifyConcurrency, logger)
	if err != nil {
		client.Close()
		logger.Error("N3 verification disabled", "error", err)
		return nil
	}
	if f, err := n3.NewEventFilter(ctx, endpoints, logger); err == nil {
		rec.UseEventFilter(f) // candidates only; verified from original blocks
	} else {
		logger.Info("N3 verification without the event filter: gaps are scanned within the budget", "error", err)
	}
	thresholds := monitor.StuckThresholds{Default: cfg.StuckThreshold, Native: cfg.StuckThresholdNative, Token: cfg.StuckThresholdToken, Message: cfg.StuckThresholdMessage}
	v, err := indexer.NewN3Verifier(client, rec, store, opStore, indexer.N3VerifyOptions{BudgetBlocks: cfg.N3VerifyScanBudgetBlocks, Batch: cfg.N3VerifyBatchBlocks, StuckAfter: thresholds.ForBridgeType}, logger)
	if err != nil {
		client.Close()
		logger.Error("N3 verification disabled", "error", err)
		return nil
	}
	return &n3VerifyWorker{client: client, verifier: v}
}

// run retries transient errors with backoff and stops when the run is
// complete or blocked (raise the budget and restart to continue).
func (w *n3VerifyWorker) run(ctx context.Context, logger *slog.Logger) {
	backoff := time.Minute
	for {
		st, err := w.verifier.Run(ctx)
		if ctx.Err() != nil {
			logger.Info("N3 verification stopped; progress is kept")
			return
		}
		if err == nil {
			logger.Info("N3 verification finished", "phase", st.Phase, "message", st.Message, "gaps", len(st.Gaps),
				"scanned_blocks", st.ScannedBlocks, "blocks_per_sec", fmt.Sprintf("%.1f", st.BlocksPerSecond()))
			return
		}
		if errors.As(err, new(indexer.PermanentError)) {
			logger.Error("N3 verification failed permanently; fix the cause and restart", "error", err)
			return
		}
		logger.Error("N3 verification failed; retrying", "error", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Minute)
	}
}

// newVerifyPreflightCommand checks N3_VERIFY_RPC_ENDPOINT and measures the
// scan rate. It never opens DB_PATH, so it runs while the server serves.
func newVerifyPreflightCommand() *cobra.Command {
	var sample uint64
	cmd := &cobra.Command{
		Use:   "verify-preflight",
		Short: "Check N3_VERIFY_RPC_ENDPOINT for N3 verification and measure its block-scan rate (no database access)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
			cfg, err := loadConfig(viper.New(), logger)
			if err != nil {
				return err
			}
			if cfg.N3VerifyRPCEndpoint == "" {
				return fmt.Errorf("set N3_VERIFY_RPC_ENDPOINT")
			}
			ctx, cancel := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer cancel()
			// A throwaway in-memory store: decoding needs one, DB_PATH is untouched.
			db, err := badger.Open(badger.DefaultOptions("").WithInMemory(true).WithLogger(nil))
			if err != nil {
				return err
			}
			defer db.Close()
			store := datastore.NewStoreFromDB(db, slog.New(slog.NewTextHandler(io.Discard, nil)))
			opStore := datastore.NewOperationStore(store, nil)
			endpoints := []string{cfg.N3VerifyRPCEndpoint}
			client, err := n3.NewClient(ctx, endpoints, cfg.N3VerifyConcurrency, logger, cfg.N3RPCCallInterval)
			if err != nil {
				return err
			}
			defer client.Close()
			n3Contracts, _ := bridgeContracts(cfg)
			rec, err := indexer.NewN3Recoverer(client, store, opStore, n3Contracts[0], n3Contracts[1], cfg.N3VerifyConcurrency, logger)
			if err != nil {
				return err
			}
			if f, err := n3.NewEventFilter(ctx, endpoints, logger); err == nil {
				rec.UseEventFilter(f)
			}
			v, err := indexer.NewN3Verifier(client, rec, store, opStore, indexer.N3VerifyOptions{Batch: cfg.N3VerifyBatchBlocks}, logger)
			if err != nil {
				return err
			}
			p, err := v.Preflight(ctx, rec, sample)
			if p != nil {
				out, _ := json.MarshalIndent(p, "", "  ")
				fmt.Println(string(out))
			}
			if err != nil {
				return err
			}
			if p.BlocksPerSecond > 0 {
				const located = 15_333_353 - 5_751_638 + 1 // the production recovery's located range (#46)
				fmt.Printf("measured %.1f blocks/s with N3_VERIFY_CONCURRENCY=%d: 10,000 blocks take %s; a full scan of the %d blocks located in 5,751,638-15,333,353 would take %s\n",
					p.BlocksPerSecond, cfg.N3VerifyConcurrency, (time.Duration(10_000/p.BlocksPerSecond) * time.Second).Round(time.Second),
					located, (time.Duration(float64(located)/p.BlocksPerSecond) * time.Second).Round(time.Minute))
			}
			return nil
		},
	}
	cmd.Flags().Uint64Var(&sample, "sample-blocks", 200, "recent blocks to decode for the rate measurement (0: skip)")
	return cmd
}
