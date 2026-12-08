package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/spf13/viper"
	echoSwagger "github.com/swaggo/echo-swagger"

	"github.com/bane-labs/bridge-indexer-backend/internal/alerter"
	"github.com/bane-labs/bridge-indexer-backend/internal/api"
	"github.com/bane-labs/bridge-indexer-backend/internal/bridgeconfig"
	"github.com/bane-labs/bridge-indexer-backend/internal/config"
	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/indexer"
	"github.com/bane-labs/bridge-indexer-backend/internal/monitor"
	"github.com/bane-labs/bridge-indexer-backend/internal/tokensymbol"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	"github.com/bane-labs/bridge-indexer-backend/pkg/blockcache"
	"github.com/bane-labs/bridge-indexer-backend/pkg/n3"
	"github.com/bane-labs/bridge-indexer-backend/pkg/neox"
)

type appRuntime struct {
	store       *datastore.Store
	opStore     *datastore.OperationStore
	n3Client    *n3.Client
	neoxClient  *neox.Client
	n3Indexer   *indexer.N3Indexer
	neoxIndexer *indexer.NeoXIndexer
	monitor     *monitor.Monitor
	operational *monitor.OperationalHealthMonitor
	// bridgeConfig serves GET /bridges/config.
	bridgeConfig *bridgeconfig.Collector
	server       *http.Server
	blockCache   *blockcache.Cache
	verify       *n3VerifyWorker
	deadlines    *indexer.ExecutionDeadlineReader
}

func loadConfig(v *viper.Viper, logger *slog.Logger) (*config.Config, error) {
	cfg, err := config.Load(v)
	if err != nil {
		return nil, fmt.Errorf("failed to load config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	logger.Info("Configuration loaded",
		"n3_endpoints", len(cfg.N3RPCEndpoints),
		"neox_endpoints", len(cfg.NeoXRPCEndpoints),
		"db_path", cfg.DBPath,
		"n3_rpc_interval", cfg.N3RPCCallInterval,
		"neox_rpc_interval", cfg.NeoXRPCCallInterval,
	)
	return cfg, nil
}

func openStore(dbPath string, logger *slog.Logger) (*datastore.Store, error) {
	if err := os.MkdirAll(dbPath, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create database directory: %w", err)
	}
	store, err := datastore.NewStore(dbPath, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize BadgerDB: %w", err)
	}
	logger.Info("Database initialized", "path", dbPath)
	return store, nil
}

func openStoreReadOnly(dbPath string, logger *slog.Logger) (*datastore.Store, error) {
	store, err := datastore.NewReadOnlyStore(dbPath, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize BadgerDB: %w", err)
	}
	logger.Info("Database initialized (read-only)", "path", dbPath)
	return store, nil
}

func (rt *appRuntime) Close(logger *slog.Logger) {
	if rt.neoxClient != nil {
		rt.neoxClient.Close()
	}
	if rt.n3Client != nil {
		rt.n3Client.Close()
	}
	if rt.verify != nil {
		rt.verify.client.Close()
	}
	if rt.store != nil {
		if err := rt.store.Close(); err != nil {
			logger.Error("Failed to close datastore", "error", err)
		}
	}
	if rt.blockCache != nil {
		if err := rt.blockCache.Close(); err != nil {
			logger.Error("Failed to close block cache", "error", err)
		}
	}
}

func buildRuntime(ctx context.Context, cfg *config.Config, logger *slog.Logger) (*appRuntime, error) {
	store, err := openStore(cfg.DBPath, logger)
	if err != nil {
		return nil, err
	}
	bridgeStateStore := datastore.NewBridgeStateStore(store)
	opStore := datastore.NewOperationStore(store, bridgeStateStore)
	// An older build may have written lifecycle records without maintaining
	// the result message index: never serve it as complete before
	// reconcileResultIndex has checked it again.
	if err := opStore.ResetResultIndex(time.Now()); err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("reset result message index: %w", err)
	}
	initializeStaticBridgeStates(bridgeStateStore, logger)
	if err := bridgeStateStore.RebuildFromOperations(logger); err != nil {
		logger.Error("Failed to rebuild bridge states from operations", "error", err)
	}

	n3PoolSize := cfg.N3SyncConcurrency
	if n3PoolSize > 500 {
		n3PoolSize = 500
	}
	n3Client, err := n3.NewClient(ctx, cfg.N3RPCEndpoints, n3PoolSize, logger, cfg.N3RPCCallInterval)
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("failed to create Neo N3 client: %w", err)
	}

	neoxClient, err := neox.NewClient(ctx, cfg.NeoXRPCEndpoints, logger, cfg.NeoXRPCCallInterval)
	if err != nil {
		n3Client.Close()
		_ = store.Close()
		return nil, fmt.Errorf("failed to create Neo X client: %w", err)
	}

	var bc *blockcache.Cache
	if cfg.BlockCacheDir != "" {
		bc, err = blockcache.New(cfg.BlockCacheDir, logger)
		if err != nil {
			neoxClient.Close()
			n3Client.Close()
			_ = store.Close()
			return nil, fmt.Errorf("failed to open block cache: %w", err)
		}
		n3Client.SetCache(bc)
		neoxClient.SetCache(bc)
		logger.Info("RPC block cache enabled", "dir", cfg.BlockCacheDir)
	}

	n3Contracts, neoxContracts := bridgeContracts(cfg)
	n3EventProc, err := indexer.NewN3EventProcessor(opStore, n3Contracts[0], n3Contracts[1], logger)
	if err != nil {
		neoxClient.Close()
		n3Client.Close()
		_ = store.Close()
		return nil, fmt.Errorf("failed to create N3 event processor: %w", err)
	}

	n3Indexer, err := indexer.NewN3Indexer(
		n3Client, store, opStore, bridgeStateStore, n3EventProc, n3Contracts,
		effectiveStartBlock(cfg.N3StartBlock, cfg.N3DeployBlock), cfg.N3SyncConcurrency, logger,
	)
	if err != nil {
		neoxClient.Close()
		n3Client.Close()
		_ = store.Close()
		return nil, fmt.Errorf("failed to create N3 indexer: %w", err)
	}

	// N3 deposit completions from Neo X events commit with the Neo X checkpoint.
	neoxEventProc := indexer.NewNeoXEventProcessor(indexer.NewCheckpointCompletions(opStore), cfg.NeoXTokenBridge, cfg.NeoXMessageBridge, logger)
	pauseDetector := monitor.NewPauseDetector(store, logger)
	neoxIndexer := indexer.NewNeoXIndexer(
		neoxClient, store, opStore, bridgeStateStore, neoxEventProc, neoxContracts,
		effectiveStartBlock(cfg.NeoXStartBlock, cfg.NeoXDeployBlock), cfg.NeoXSyncConcurrency, logger, pauseDetector,
	)

	multiAlerter := buildAlerter(cfg, logger)
	stuckDetector := monitor.NewStuckDetector(opStore, multiAlerter, monitor.StuckThresholds{
		Default: cfg.StuckThreshold,
		Native:  cfg.StuckThresholdNative,
		Token:   cfg.StuckThresholdToken,
		Message: cfg.StuckThresholdMessage,
	}, logger)
	healthAgg := monitor.NewHealthAggregator(opStore, pauseDetector, logger)
	mon := monitor.NewMonitor(stuckDetector, pauseDetector, healthAgg, logger)
	n3Bridge, err := util.Uint160DecodeStringLE(strings.TrimPrefix(cfg.N3NeoXBridge, "0x"))
	if err != nil {
		return nil, fmt.Errorf("N3_NEOX_BRIDGE: %w", err)
	}
	n3Message, err := util.Uint160DecodeStringLE(strings.TrimPrefix(cfg.N3MessageBridge, "0x"))
	if err != nil {
		return nil, fmt.Errorf("N3_MESSAGE_BRIDGE: %w", err)
	}
	// One sync computation for health and GET /sync/instances.
	syncComputer := monitor.NewSyncComputer(bridgeStateStore, logger)
	operational := monitor.NewOperationalHealthMonitor(store, opStore, syncComputer,
		map[string]monitor.ChainObserver{
			"neo_n3": {
				Tip: func(ctx context.Context) (uint64, error) {
					count, err := n3Client.GetBlockCount(ctx)
					if err != nil {
						return 0, err
					}
					if count == 0 {
						return 0, errors.New("empty N3 chain")
					}
					return uint64(count) - 1, nil
				},
				Pauses: monitor.N3PauseReader(n3Client.InvokeFunction, n3Bridge, n3Message),
			},
			"neo_x": {
				Tip: neoxClient.BlockNumber,
				Pauses: monitor.NeoXPauseReader(func(ctx context.Context, to common.Address, data []byte) ([]byte, error) {
					return neoxClient.CallContract(ctx, ethereum.CallMsg{To: &to, Data: data})
				}, common.HexToAddress(cfg.NeoXTokenBridge), common.HexToAddress(cfg.NeoXMessageBridge)),
			},
		},
		monitor.OperationalHealthConfig{Interval: cfg.HealthCheckInterval, RPCFailureWindow: cfg.HealthRPCFailure, StallWindow: cfg.HealthStall, RelayWindow: cfg.HealthRelay,
			// The stuck alerts' thresholds, so health and alerts agree on overdue.
			RelayAfter: monitor.StuckThresholds{Default: cfg.StuckThreshold, Native: cfg.StuckThresholdNative, Token: cfg.StuckThresholdToken, Message: cfg.StuckThresholdMessage}.ForBridgeType},
		logger)
	stuckDetector.SetIndexedToTip(operational.IndexedToTip)
	stuckDetector.SetPaused(operational.OperationPaused)

	bridgeConfig := bridgeconfig.New(bridgeconfig.Chains{
		N3Invoke: n3Client.InvokeFunction, N3Count: n3Client.MinBlockCount,
		NeoXCall: func(ctx context.Context, to common.Address, data []byte, block *big.Int) ([]byte, error) {
			return neoxClient.CallContractAt(ctx, ethereum.CallMsg{To: &to, Data: data}, block)
		},
		NeoXBlock: neoxClient.BlockNumber, N3Bridge: n3Bridge, N3Message: n3Message,
		NeoXBridge: common.HexToAddress(cfg.NeoXTokenBridge), NeoXMessage: common.HexToAddress(cfg.NeoXMessageBridge),
	}, logger)
	connectBridgeConfig(bridgeConfig, syncComputer, n3Indexer, neoxIndexer)

	e := newHTTPAPI(cfg, store, opStore, healthAgg, operational, syncComputer, bridgeConfig, logger)
	server := &http.Server{
		Addr:              ":" + cfg.ServerPort,
		Handler:           e,
		ReadHeaderTimeout: 5 * time.Second,
	}

	verify := buildN3VerifyWorker(ctx, cfg, store, opStore, logger)
	deadlines := &indexer.ExecutionDeadlineReader{Store: opStore, N3: n3Client.InvokeFunction, N3Contract: n3Message,
		NeoX: func(ctx context.Context, to common.Address, data []byte) ([]byte, error) {
			return neoxClient.CallContract(ctx, ethereum.CallMsg{To: &to, Data: data})
		},
		NeoXContract: common.HexToAddress(cfg.NeoXMessageBridge), Limit: executionDeadlineReadsPerRun,
		RetryAfter: time.Hour, Logger: logger, Now: time.Now}
	return &appRuntime{
		store:        store,
		opStore:      opStore,
		n3Client:     n3Client,
		neoxClient:   neoxClient,
		n3Indexer:    n3Indexer,
		neoxIndexer:  neoxIndexer,
		monitor:      mon,
		operational:  operational,
		bridgeConfig: bridgeConfig,
		server:       server,
		blockCache:   bc,
		verify:       verify,
		deadlines:    deadlines,
	}, nil
}

// configChangeReporter is an indexer that reports configuration events.
type configChangeReporter interface {
	SetConfigChangeNotifier(notify func(chain string, height uint64))
}

// connectBridgeConfig lets the indexers trigger configuration refreshes,
// derives amount formats of unlisted token pairs from the collector (#68),
// and lets the sync computation confirm unused registered token sides from
// its contract reads (#72).
func connectBridgeConfig(c *bridgeconfig.Collector, sync *monitor.SyncComputer, indexers ...configChangeReporter) {
	types.SetTokenAmountDecimals(c.AmountDecimals)
	sync.SetTokenPairs(c.TokenPairs)
	for _, idx := range indexers {
		idx.SetConfigChangeNotifier(c.Notify)
	}
}

func initializeStaticBridgeStates(bridgeStateStore *datastore.BridgeStateStore, logger *slog.Logger) {
	for _, inst := range []struct {
		bt, src, dst string
	}{
		{"native", "neo_n3", "neo_x"},
		{"native", "neo_x", "neo_n3"},
		{"message", "neo_n3", "neo_x"},
		{"message", "neo_x", "neo_n3"},
	} {
		id := datastore.BuildInstanceID(inst.bt, inst.src, inst.dst, nil, nil)
		if _, err := bridgeStateStore.GetBridgeState(id); err == datastore.ErrNotFound {
			initState := &types.DirectionalBridgeState{
				InstanceID: id,
				BridgeType: types.BridgeType(inst.bt),
				SrcChain:   inst.src,
				DstChain:   inst.dst,
			}
			if initErr := bridgeStateStore.SaveBridgeState(initState); initErr != nil {
				logger.Warn("Failed to initialize bridge state", "instance_id", id, "error", initErr)
			}
		} else if err != nil {
			logger.Error("Failed to check bridge state at startup", "instance_id", id, "error", err)
		}
	}
}

func buildAlerter(cfg *config.Config, logger *slog.Logger) alerter.Alerter {
	var alerters []alerter.Alerter
	if cfg.DiscordConfigured() {
		alerters = append(alerters, alerter.NewDiscordAlerter(cfg.DiscordWebhookURL))
		logger.Info("Discord alerting enabled")
	}
	if cfg.SMTPConfigured() {
		alerters = append(alerters, alerter.NewEmailAlerter(
			cfg.SMTPHost, cfg.SMTPPort, cfg.SMTPUser, cfg.SMTPPass, cfg.SMTPFrom, cfg.AlertRecipients,
		))
		logger.Info("Email alerting enabled")
	}
	if len(alerters) == 0 {
		alerters = append(alerters, &alerter.NoopAlerter{})
		logger.Info("No alerting channels configured, using noop")
	}
	return alerter.NewMultiAlerter(alerters...)
}

func newHTTPAPI(
	cfg *config.Config,
	store *datastore.Store,
	opStore *datastore.OperationStore,
	healthAgg *monitor.HealthAggregator,
	operational *monitor.OperationalHealthMonitor,
	syncComputer *monitor.SyncComputer,
	bridgeConfig *bridgeconfig.Collector,
	logger *slog.Logger,
) *echo.Echo {
	e := echo.New()
	e.HideBanner = true
	if len(cfg.CORSAllowedOrigins) > 0 {
		e.Use(middleware.CORSWithConfig(middleware.CORSConfig{
			Skipper:          func(c echo.Context) bool { return c.Request().URL.Path == "/mcp" },
			AllowOrigins:     cfg.CORSAllowedOrigins,
			AllowMethods:     []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions},
			AllowHeaders:     []string{echo.HeaderOrigin, echo.HeaderContentType, echo.HeaderAccept, echo.HeaderAuthorization, echo.HeaderXRequestedWith, "X-Request-Id"},
			ExposeHeaders:    []string{"X-Request-Id"},
			AllowCredentials: cfg.CORSAllowCredentials,
			MaxAge:           int((12 * time.Hour).Seconds()),
		}))
		logger.Info("CORS enabled", "origins", len(cfg.CORSAllowedOrigins), "credentials", cfg.CORSAllowCredentials)
	} else {
		logger.Info("CORS disabled, no allowed origins configured")
	}
	symbolResolver := tokensymbol.New(cfg.N3RPCEndpoints, cfg.NeoXRPCEndpoints)
	handler := api.NewHandler(store, opStore, healthAgg, syncComputer, symbolResolver)
	handler.SetOperationalHealth(operational)
	handler.SetBridgeConfig(bridgeConfig)
	api.RegisterRoutes(e, handler)
	if cfg.MCPEnabled {
		api.RegisterMCP(e, handler, cfg.CORSAllowedOrigins)
	}
	e.GET("/swagger/*", echoSwagger.WrapHandler)
	logger.Info("API routes registered")
	return e
}

func bridgeContracts(cfg *config.Config) (n3Contracts []string, neoxContracts []string) {
	n3Contracts = []string{
		strings.TrimPrefix(cfg.N3NeoXBridge, "0x"),
		strings.TrimPrefix(cfg.N3MessageBridge, "0x"),
	}
	neoxContracts = []string{cfg.NeoXTokenBridge, cfg.NeoXMessageBridge}
	return n3Contracts, neoxContracts
}

// Each message's deadline is read once, so this bounds the RPC load, not
// the backlog: existing executable messages are read within minutes.
const (
	executionDeadlineReadsPerRun = 20
	executionDeadlineInterval    = time.Minute
)

// runExecutionDeadlines stores the recorded execution deadline of arrived
// executable messages, a bounded batch per interval, until ctx ends.
func runExecutionDeadlines(ctx context.Context, r *indexer.ExecutionDeadlineReader, logger *slog.Logger) {
	for {
		if n, err := r.RunOnce(ctx); err != nil {
			logger.Error("Execution deadline reads failed", "error", err)
		} else if n > 0 {
			logger.Info("Stored execution deadlines", "count", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(executionDeadlineInterval):
		}
	}
}

// reconcileResultIndex rebuilds the result message index from the stored
// records, in bounded batches, until it is complete. It reads only stored
// records and resumes from its cursor; live indexing maintains the index
// alongside it.
func reconcileResultIndex(ctx context.Context, opStore *datastore.OperationStore, logger *slog.Logger) {
	const batch = 500
	for ctx.Err() == nil {
		st, err := opStore.ReconcileResultIndex(batch, time.Now())
		switch {
		case err != nil:
			logger.Error("Result message index reconciliation failed; retrying", "error", err)
		case st.Complete:
			logger.Info("Result message index complete", "records", st.Records, "entries", st.Entries, "removed", st.Removed)
			return
		default:
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Minute):
		}
	}
}

func effectiveStartBlock(startBlock, deployBlock uint64) uint64 {
	if deployBlock > startBlock {
		return deployBlock
	}
	return startBlock
}

func startBackgroundWorkers(ctx context.Context, cfg *config.Config, rt *appRuntime, logger *slog.Logger) {
	if rt.verify != nil {
		go func() {
			logger.Info("Starting N3 verification", "scan_budget_blocks", cfg.N3VerifyScanBudgetBlocks)
			rt.verify.run(ctx, logger)
		}()
	}
	go func() {
		logger.Info("Starting N3 indexer")
		if err := rt.n3Indexer.Start(ctx); err != nil {
			logger.Error("N3 indexer error", "error", err)
		}
	}()
	go func() {
		logger.Info("Starting NeoX indexer")
		if err := rt.neoxIndexer.Start(ctx); err != nil {
			logger.Error("NeoX indexer error", "error", err)
		}
	}()
	go runExecutionDeadlines(ctx, rt.deadlines, logger)
	go reconcileResultIndex(ctx, rt.opStore, logger)
	go func() {
		logger.Info("Starting operational health checks", "interval", cfg.HealthCheckInterval)
		rt.operational.Run(ctx)
	}()
	go func() {
		logger.Info("Starting bridge configuration refresh", "interval", bridgeconfig.RefreshInterval)
		rt.bridgeConfig.Run(ctx)
	}()
	go func() {
		logger.Info("Starting monitor")
		if err := rt.monitor.Start(ctx); err != nil {
			logger.Error("Monitor error", "error", err)
		}
	}()
	if cfg.AutoBackfillEnabled {
		go runAutoBackfillWhenSynced(ctx, cfg, rt, logger)
	} else {
		logger.Info("Auto-backfill disabled")
	}
}

func runAutoBackfillWhenSynced(ctx context.Context, cfg *config.Config, rt *appRuntime, logger *slog.Logger) {
	var backfillOnce sync.Once
	const syncGapThreshold uint64 = 50
	const requiredConsecutive = 3

	n3ConsecutiveSynced := 0
	neoxConsecutiveSynced := 0
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		neoxChainHeight, err := rt.neoxClient.BlockNumber(ctx)
		if err != nil {
			logger.Warn("Auto-backfill: failed to get NeoX chain height", "error", err)
			neoxConsecutiveSynced = 0
			continue
		}
		neoxState, err := rt.store.GetIndexerState("neo_x")
		if err != nil {
			if errors.Is(err, datastore.ErrNotFound) {
				neoxConsecutiveSynced = 0
				continue
			}
			logger.Warn("Auto-backfill: failed to get NeoX indexer state", "error", err)
			neoxConsecutiveSynced = 0
			continue
		}
		if neoxChainHeight-neoxState.LastBlockHeight < syncGapThreshold {
			neoxConsecutiveSynced++
		} else {
			neoxConsecutiveSynced = 0
		}

		n3BlockCount, err := rt.n3Client.GetBlockCount(ctx)
		if err != nil {
			logger.Warn("Auto-backfill: failed to get N3 chain height", "error", err)
			n3ConsecutiveSynced = 0
			continue
		}
		n3ChainHeight := uint64(n3BlockCount) - 1
		n3State, err := rt.store.GetIndexerState("neo_n3")
		if err != nil {
			if errors.Is(err, datastore.ErrNotFound) {
				n3ConsecutiveSynced = 0
				continue
			}
			logger.Warn("Auto-backfill: failed to get N3 indexer state", "error", err)
			n3ConsecutiveSynced = 0
			continue
		}
		if n3ChainHeight-n3State.LastBlockHeight < syncGapThreshold {
			n3ConsecutiveSynced++
		} else {
			n3ConsecutiveSynced = 0
		}

		if neoxConsecutiveSynced >= requiredConsecutive && n3ConsecutiveSynced >= requiredConsecutive {
			backfillOnce.Do(func() {
				stuck := types.StatusStuck
				stuckCount, countErr := rt.opStore.CountOperations(datastore.OperationFilter{Status: &stuck})
				if countErr != nil {
					logger.Warn("Auto-backfill: failed to count stuck operations", "error", countErr)
					return
				}
				if stuckCount == 0 {
					logger.Info("Both chains synced, skipping auto-backfill (no stuck operations)")
					return
				}
				logger.Info("Both chains synced, running backfill...")
				n3Contracts, neoxContracts := bridgeContracts(cfg)
				bf := indexer.NewBackfiller(rt.opStore, rt.neoxClient, rt.n3Client, neoxContracts, n3Contracts, logger)
				resolved, err := bf.Run(ctx)
				if err != nil {
					logger.Error("Auto-backfill failed", "error", err)
					return
				}
				logger.Info("Auto-backfill complete", "resolved", resolved)
			})
			return
		}
	}
}

func runServerLoop(cancel context.CancelFunc, srv *http.Server, port string, logger *slog.Logger) error {
	serverErrCh := make(chan error, 1)
	go func() {
		logger.Info("Bridge Indexer Backend starting", "port", port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	select {
	case sig := <-sigCh:
		logger.Info("Shutdown signal received", "signal", sig)
	case err := <-serverErrCh:
		logger.Error("Server failed", "error", err)
	}

	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("Shutdown error", "error", err)
	}
	logger.Info("Bridge Indexer Backend stopped")
	return nil
}
