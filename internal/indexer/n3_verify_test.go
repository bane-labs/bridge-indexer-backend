package indexer

// Synthetic chain: contract nonces, storage, executable states and blocks
// are modelled in memory; the datastore is a real in-memory Badger.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

var (
	vStart  = n3BridgeDeployedAt
	vTarget = n3BridgeDeployedAt + 1000
	vLive   = n3BridgeDeployedAt + 1200
	vTime   = time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	vToken  = util.Uint160{0xaa, 1}
	vNeoX   = "00000000000000000000000000000000000000bb"
)

type fakeBlock struct {
	ops        []*types.BridgeOperation
	obs        []datastore.LifecycleObservation
	unresolved []datastore.UnresolvedN3TokenClaim // claims the decoder cannot pair
}

type fakeChain struct {
	height    uint64
	hashes    map[uint64]string // overrides "h<height>"
	nonces    map[string]uint64 // method or method/<token>
	storage   map[string][][]byte
	executed  map[uint64]*bool // nil: no executable state
	blocks    map[uint64]fakeBlock
	locator   bool
	scans     [][2]uint64
	fetches   int
	onScan    func(from, to uint64) error
	advanceOn int // the height moves once after this many Height calls
	calls     int
	// onFindStorage runs once, during the first storage read.
	onFindStorage func()
	execResults   map[uint64]*result.Invoke // real getExecutableState results by nonce
}

func (c *fakeChain) hash(h uint64) string {
	if s, ok := c.hashes[h]; ok {
		return s
	}
	return fmt.Sprintf("h%d", h)
}

func (c *fakeChain) Height(context.Context) (uint64, error) {
	c.calls++
	if c.advanceOn > 0 && c.calls == c.advanceOn {
		c.height++
	}
	return c.height, nil
}
func (c *fakeChain) BlockHash(_ context.Context, h uint64) (string, error) { return c.hash(h), nil }

func (c *fakeChain) Invoke(_ context.Context, contract util.Uint160, method string, params ...smartcontract.Parameter) (*result.Invoke, error) {
	halt := func(it stackitem.Item) (*result.Invoke, error) {
		return &result.Invoke{State: vmstate.Halt.String(), Stack: []stackitem.Item{it}}, nil
	}
	switch method {
	case "getRegisteredTokens":
		return halt(stackitem.NewArray([]stackitem.Item{stackitem.NewByteArray(vToken.BytesBE())}))
	case "tokenDepositNonce", "tokenWithdrawalNonce":
		return halt(stackitem.Make(c.nonces[method+"/"+params[0].Value.(util.Uint160).StringLE()]))
	case "getExecutableState":
		if r, ok := c.execResults[params[0].Value.(*big.Int).Uint64()]; ok {
			return r, nil
		}
		done := c.executed[params[0].Value.(*big.Int).Uint64()]
		if done == nil {
			return &result.Invoke{State: vmstate.Fault.String(), FaultException: "Executable state not found"}, nil
		}
		return halt(stackitem.NewStruct([]stackitem.Item{stackitem.NewBool(*done), stackitem.Make(0)}))
	}
	return halt(stackitem.Make(c.nonces[method]))
}

func (c *fakeChain) FindStorage(_ context.Context, _ util.Uint160, prefix []byte) ([]result.KeyValue, error) {
	if c.onFindStorage != nil {
		c.onFindStorage()
		c.onFindStorage = nil
	}
	var out []result.KeyValue
	for _, k := range c.storage[string(prefix)] {
		out = append(out, result.KeyValue{Key: append(slices.Clone(prefix), k...)})
	}
	return out, nil
}

func (c *fakeChain) batch(from, to uint64) datastore.RecoveryBatch {
	var b datastore.RecoveryBatch
	for h := from; h <= to; h++ {
		b.Operations = append(b.Operations, c.blocks[h].ops...)
		b.Observations = append(b.Observations, c.blocks[h].obs...)
		b.UnresolvedClaims = append(b.UnresolvedClaims, c.blocks[h].unresolved...)
	}
	return b
}

func (c *fakeChain) Scan(_ context.Context, from, to uint64) (datastore.RecoveryRange, datastore.RecoveryBatch, error) {
	if c.onScan != nil {
		if err := c.onScan(from, to); err != nil {
			return datastore.RecoveryRange{}, datastore.RecoveryBatch{}, err
		}
	}
	c.scans = append(c.scans, [2]uint64{from, to})
	return datastore.RecoveryRange{Chain: chainN3, From: from, To: to, FromParentHash: c.hash(from - 1), ToHash: c.hash(to), VerifiedPaths: datastore.BaseRecoveryPaths(chainN3)}, c.batch(from, to), nil
}

func (c *fakeChain) Candidates(_ context.Context, from, to uint64) ([]uint32, bool) {
	if !c.locator {
		return nil, false
	}
	var out []uint32
	for h := range c.blocks {
		if h >= from && h <= to {
			out = append(out, uint32(h))
		}
	}
	slices.Sort(out)
	return out, true
}

func (c *fakeChain) Fetch(_ context.Context, from, to uint64, heights []uint32) (datastore.RecoveryRange, datastore.RecoveryBatch, error) {
	c.fetches++
	var b datastore.RecoveryBatch
	for _, h := range heights {
		b.Operations = append(b.Operations, c.blocks[uint64(h)].ops...)
		b.Observations = append(b.Observations, c.blocks[uint64(h)].obs...)
	}
	return datastore.RecoveryRange{Chain: chainN3, From: from, To: to, FromParentHash: c.hash(from - 1), ToHash: c.hash(to), VerifiedPaths: datastore.BaseRecoveryPaths(chainN3), LocatedBy: datastore.EventFilterLocator}, b, nil
}

// Evidence builders.
func vEvidence(h uint64, pos string, payload any) datastore.LifecycleEvidence {
	raw, _ := json.Marshal(payload)
	return datastore.LifecycleEvidence{Kind: "notification", Chain: chainN3, Contract: "bridge", BlockHeight: h, BlockHash: fmt.Sprintf("h%d", h), TxHash: fmt.Sprintf("tx%d-%s", h, pos), ObservedAt: vTime, Position: pos, Payload: raw}
}

func nativeDeposit(nonce, h uint64) fakeBlock {
	return fakeBlock{ops: []*types.BridgeOperation{{BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: nonce, SourceChain: chainN3, DestinationChain: chainNeoX,
		SourceBlockHeight: h, SourceTxHash: fmt.Sprintf("dep%d", nonce), Timestamp: vTime, Status: types.StatusPending}}}
}

func nativeRelay(nonce, h uint64, fact datastore.LifecycleFact) fakeBlock {
	id := datastore.OperationIdentity{BridgeType: types.BridgeTypeNative, Direction: types.DirectionWithdrawal, Nonce: nonce}
	return fakeBlock{obs: []datastore.LifecycleObservation{
		{Identity: id, Fact: datastore.FactSettlement, Evidence: vEvidence(h, fmt.Sprintf("%d:0", nonce), map[string]string{"root": "r"})},
		{Identity: id, Fact: fact, Evidence: vEvidence(h, fmt.Sprintf("%d:1", nonce), map[string]string{"amount": "1"})},
	}}
}

func nativeClaim(nonce, h uint64) fakeBlock {
	id := datastore.OperationIdentity{BridgeType: types.BridgeTypeNative, Direction: types.DirectionWithdrawal, Nonce: nonce}
	return fakeBlock{obs: []datastore.LifecycleObservation{{Identity: id, Fact: datastore.FactClaim, Evidence: vEvidence(h, fmt.Sprintf("c%d", nonce), map[string]string{"amount": "1"})}}}
}

func messageRelay(nonce, h uint64) fakeBlock {
	id := datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionWithdrawal, Nonce: nonce}
	return fakeBlock{obs: []datastore.LifecycleObservation{{Identity: id, Fact: datastore.FactSettlement,
		Evidence: vEvidence(h, fmt.Sprintf("m%d", nonce), map[string]any{"root": "r", "store": map[string]string{"metadata": "40", "position": "1", "contract": "message"}})}}}
}

func tokenRelay(nonce, h uint64) fakeBlock {
	id := datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionWithdrawal, Nonce: nonce, SourceToken: vNeoX, DestinationToken: vToken.StringLE()}
	return fakeBlock{obs: []datastore.LifecycleObservation{
		{Identity: id, Fact: datastore.FactSettlement, Evidence: vEvidence(h, fmt.Sprintf("t%d:0", nonce), map[string]string{"root": "r"})},
		{Identity: id, Fact: datastore.FactDistribution, Evidence: vEvidence(h, fmt.Sprintf("t%d:1", nonce), map[string]string{"amount": "1"})},
	}}
}

type verifyFixture struct {
	t       *testing.T
	store   *datastore.Store
	opStore *datastore.OperationStore
	chain   *fakeChain
	v       *N3Verifier
}

// newVerifyFixture records the given blocks as a located recovery of
// [vStart, vTarget] (with the chain holding every block in full), a live
// checkpoint at vLive, and contract nonces matching all blocks.
func newVerifyFixture(t *testing.T, stored, chainOnly map[uint64]fakeBlock) *verifyFixture {
	t.Helper()
	opts := badger.DefaultOptions("").WithInMemory(true)
	opts.Logger = nil
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	store := datastore.NewStoreFromDB(db, slog.New(slog.NewTextHandler(io.Discard, nil)))
	opStore := datastore.NewOperationStore(store, datastore.NewBridgeStateStore(store))
	contracts := []string{"bridge", "message"}
	if err := opStore.BeginRecovery(datastore.RecoveryManifest{Chain: chainN3, TrustedIndex: datastore.EventFilterLocator, WatchedContracts: contracts,
		ImplementationRanges: []string{"v"}, RequiredPaths: datastore.BaseRecoveryPaths(chainN3), StartHeight: vStart, TargetHeight: vTarget, TargetHash: fmt.Sprintf("h%d", vTarget), NextHeight: vStart}); err != nil {
		t.Fatal(err)
	}
	c := &fakeChain{height: vLive, nonces: map[string]uint64{}, storage: map[string][][]byte{}, executed: map[uint64]*bool{}, blocks: map[uint64]fakeBlock{}}
	var located datastore.RecoveryBatch
	for h, b := range stored {
		c.blocks[h] = b
		located.Operations = append(located.Operations, b.ops...)
		located.Observations = append(located.Observations, b.obs...)
	}
	for h, b := range chainOnly {
		c.blocks[h] = b
	}
	for _, b := range c.blocks {
		for _, op := range b.ops {
			key := map[types.BridgeType]string{types.BridgeTypeNative: "nativeDepositNonce", types.BridgeTypeMessage: "neoToEvmNonce"}[op.BridgeType]
			c.nonces[key] = max(c.nonces[key], op.Nonce)
		}
		for _, o := range b.obs {
			if o.Fact != datastore.FactSettlement {
				continue
			}
			key := map[types.BridgeType]string{types.BridgeTypeNative: "nativeWithdrawalNonce", types.BridgeTypeMessage: "evmToNeoNonce", types.BridgeTypeToken: "tokenWithdrawalNonce/" + vToken.StringLE()}[o.Identity.BridgeType]
			c.nonces[key] = max(c.nonces[key], o.Identity.Nonce)
		}
	}
	if _, err := opStore.CommitRecoveryRange(datastore.RecoveryRange{Chain: chainN3, From: vStart, To: vTarget, FromParentHash: "", ToHash: fmt.Sprintf("h%d", vTarget),
		VerifiedPaths: datastore.BaseRecoveryPaths(chainN3), LocatedBy: datastore.EventFilterLocator}, located); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveIndexerState(&types.IndexerState{Chain: chainN3, LastBlockHeight: vLive}); err != nil {
		t.Fatal(err)
	}
	v := (&N3Verifier{opStore: opStore, store: store, reader: c, scanner: c, contracts: contracts, network: mainnetN3Network,
		opts: N3VerifyOptions{Batch: 50, Poll: time.Millisecond}}).withDefaults()
	return &verifyFixture{t: t, store: store, opStore: opStore, chain: c, v: v}
}

func (f *verifyFixture) run() *datastore.VerificationState {
	f.t.Helper()
	st, err := f.v.Run(context.Background())
	if err != nil {
		f.t.Fatalf("run: %v (state %+v)", err, st)
	}
	return st
}

func (f *verifyFixture) manifest() *datastore.RecoveryManifest {
	f.t.Helper()
	m, err := f.opStore.GetRecoveryManifest(chainN3)
	if err != nil {
		f.t.Fatal(err)
	}
	return m
}

func bp(b bool) *bool { return &b }

// Complete evidence: the reconciliation concludes, the located ranges move
// to reconciled, and the handoff at the anchor makes coverage proven.
func TestN3VerifyConcludesAndHandsOff(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{
		vStart + 10: nativeDeposit(1, vStart+10), vStart + 20: nativeDeposit(2, vStart+20),
		vStart + 30: nativeRelay(1, vStart+30, datastore.FactDistribution), vStart + 40: nativeRelay(2, vStart+40, datastore.FactClaimable),
		vStart + 50: messageRelay(1, vStart+50), vStart + 60: tokenRelay(1, vStart+60),
	}, nil)
	f.chain.storage[string([]byte{0x0b})] = [][]byte{{2}} // nonce 2 still claimable
	f.chain.executed[1] = bp(false)                       // message 1: executable, not executed
	st := f.run()
	if st.Phase != "complete" || st.OpenClaimables != 1 || st.PendingExecutions != 1 || len(st.Gaps) != 0 || st.ScannedBlocks != 0 {
		t.Fatalf("state: %+v", st)
	}
	m := f.manifest()
	if len(m.UnverifiedRanges) != 0 || len(m.ReconciledRanges) != 1 || m.Reconciliation == nil || m.Reconciliation.Anchor.Height != vLive || m.Reconciliation.Anchor.Hash != fmt.Sprintf("h%d", vLive) {
		t.Fatalf("manifest: %+v", m)
	}
	rs, err := f.opStore.RecoveryStatus(chainN3)
	if err != nil || !rs.Complete || !rs.HandoffReady {
		t.Fatalf("status: %+v %v", rs, err)
	}
	if c, _ := f.opStore.DestinationCoverage(chainN3); c.Proven {
		t.Fatal("coverage proven before the handoff")
	}
	if _, err := f.opStore.MarkRecoveryHandoff(chainN3, vStart); err != nil {
		t.Fatal(err)
	}
	if c, _ := f.opStore.DestinationCoverage(chainN3); !c.Proven || c.ProvenThrough != vLive {
		t.Fatalf("coverage: %+v", c)
	}
	if err := f.opStore.ExtendRecoveryTarget(chainN3, vLive, "x"); err == nil {
		t.Fatal("a reconciled manifest was extended")
	}
}

// An interior missing nonce is bracketed by its neighbours' blocks; the
// plugin's candidate block resolves it without a full scan.
func TestN3VerifyLocatesInteriorGap(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{
		vStart + 10: nativeDeposit(1, vStart+10), vStart + 30: nativeDeposit(3, vStart+30),
	}, map[uint64]fakeBlock{vStart + 20: nativeDeposit(2, vStart+20)})
	f.chain.locator = true
	st := f.run()
	if st.Phase != "complete" || f.chain.fetches != 1 || st.ScannedBlocks != 0 || st.InsertedOps != 1 {
		t.Fatalf("state: %+v fetches %d", st, f.chain.fetches)
	}
	if op, err := f.opStore.GetOperation(types.BridgeTypeNative, types.DirectionDeposit, 2); err != nil || op.SourceBlockHeight != vStart+20 {
		t.Fatalf("recovered operation: %+v %v", op, err)
	}
	// Candidate blocks prove nothing about the unlisted ones: no range was
	// verified by them; the conclusion cleared the ranges instead.
	if m := f.manifest(); m.Reconciliation == nil || len(m.ReconciledRanges) != 1 || m.ReconciledRanges[0] != (datastore.BlockRange{From: vStart, To: vTarget}) {
		t.Fatalf("manifest: %+v", m)
	}
}

// Without a locator, a trailing gap is scanned in bounded batches within
// the budget; an interruption resumes from the persisted cursor, and the
// scanned blocks leave the unverified ranges.
func TestN3VerifyScansAndResumes(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 10: nativeDeposit(1, vStart+10)},
		map[uint64]fakeBlock{vStart + 150: nativeDeposit(2, vStart+150)})
	f.v.opts.BudgetBlocks = 10_000
	calls := 0
	f.chain.onScan = func(from, to uint64) error {
		calls++
		if calls == 2 {
			return errors.New("connection reset")
		}
		return nil
	}
	if _, err := f.v.Run(context.Background()); err == nil {
		t.Fatal("interrupted run reported success")
	}
	st, _ := f.opStore.GetVerificationState()
	if len(st.Gaps) != 1 || st.Gaps[0].ScanNext != vStart+60 || st.Gaps[0].From != vStart+10 || st.Gaps[0].To != vLive || st.LastError == "" {
		t.Fatalf("interrupted state: %+v", st)
	}
	if m := f.manifest(); !slices.Equal(m.UnverifiedRanges, []datastore.BlockRange{{From: vStart, To: vStart + 9}, {From: vStart + 60, To: vTarget}}) {
		t.Fatalf("first batch not verified: %+v", m.UnverifiedRanges)
	}
	f.chain.onScan = nil
	st = f.run()
	if st.Phase != "complete" || f.chain.scans[0] != [2]uint64{vStart + 10, vStart + 59} || f.chain.scans[1][0] != vStart+60 {
		t.Fatalf("resume: %+v scans %v", st, f.chain.scans)
	}
	if op, err := f.opStore.GetOperation(types.BridgeTypeNative, types.DirectionDeposit, 2); err != nil || op.SourceBlockHeight != vStart+150 {
		t.Fatalf("scanned operation: %+v %v", op, err)
	}
}

// A gap beyond the budget blocks the run: nothing is cleared, coverage
// stays unproven, and no negative conclusion follows from the nonce check.
func TestN3VerifyBlockedOverBudget(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 10: nativeDeposit(1, vStart+10)},
		map[uint64]fakeBlock{vStart + 150: nativeDeposit(2, vStart+150)})
	f.v.opts.BudgetBlocks = 100
	st := f.run()
	g := st.Gaps[0]
	if st.Phase != "blocked" || len(st.Gaps) != 1 || g.Status != datastore.GapOverBudget || st.ScannedBlocks != 100 || g.ScanNext != g.From+100 {
		t.Fatalf("state: %+v", st)
	}
	// The scanned part is verified; nothing is concluded.
	if m := f.manifest(); m.Reconciliation != nil || !slices.Equal(m.UnverifiedRanges, []datastore.BlockRange{{From: vStart, To: g.From - 1}, {From: g.From + 100, To: vTarget}}) {
		t.Fatalf("manifest: %+v", m)
	}
	if rs, _ := f.opStore.RecoveryStatus(chainN3); rs.Complete {
		t.Fatal("complete with a gap")
	}
	if _, err := f.opStore.MarkRecoveryHandoff(chainN3, vStart); err == nil {
		t.Fatal("handoff with a gap")
	}
}

// Sparse facts follow contract state: a claimable gone from storage needs
// its claim, an executed message its execution; found, they conclude.
func TestN3VerifyClaimsAndExecutions(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{
		vStart + 30: nativeRelay(1, vStart+30, datastore.FactClaimable), vStart + 50: messageRelay(1, vStart+50),
	}, map[uint64]fakeBlock{vStart + 1100: nativeClaim(1, vStart+1100)})
	f.chain.executed[1] = bp(true) // executed on chain, no execution evidence
	st := f.run()
	kinds := []string{}
	for _, g := range st.Gaps {
		kinds = append(kinds, g.Kind+":"+g.Status)
	}
	slices.Sort(kinds)
	if st.Phase != "blocked" || !slices.Equal(kinds, []string{"claim:over_budget", "execution:over_budget"}) {
		t.Fatalf("state: %+v", st)
	}
	if st.Gaps[0].To != vLive {
		t.Fatalf("sparse bracket: %+v", st.Gaps[0])
	}
	// The plugin finds the claim; the message turns out not executable.
	f.chain.locator = true
	f.chain.executed[1] = nil
	st = f.run()
	if st.Phase != "complete" || st.OpenClaimables != 0 {
		t.Fatalf("after locating: %+v", st)
	}
	if l, _ := f.opStore.GetLifecycle(datastore.OperationIdentity{BridgeType: types.BridgeTypeNative, Direction: types.DirectionWithdrawal, Nonce: 1}); l.Claim == nil {
		t.Fatal("claim evidence not stored")
	}
}

// Known-block gaps (stored settlement without its distribution) refetch
// that one block, even without a budget; reads that span a new block are
// bounded by both heights; an unresolved N3 claim blocks the conclusion.
func TestN3VerifyKnownBlockAndUnresolvedClaim(t *testing.T) {
	relay := nativeRelay(1, vStart+30, datastore.FactDistribution)
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 30: {obs: relay.obs[:1]}}, nil)
	f.chain.blocks[vStart+30] = relay
	f.chain.advanceOn = 2 // the first anchor reads span a new block
	if err := f.store.SaveIndexerState(&types.IndexerState{Chain: chainN3, LastBlockHeight: vLive + 1}); err != nil {
		t.Fatal(err)
	}
	st := f.run()
	if st.Phase != "complete" || st.RefetchedBlocks != 1 || st.ScannedBlocks != 0 || f.chain.scans[0] != [2]uint64{vStart + 30, vStart + 30} || st.Anchor.Height != vLive+1 || st.Anchor.Through != vLive+1 {
		t.Fatalf("state: %+v scans %v", st, f.chain.scans)
	}

	g := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 10: nativeDeposit(1, vStart+10)}, nil)
	claim := datastore.UnresolvedN3TokenClaim{Nonce: 9, DestinationToken: "t", Reason: "missing_claimable_pair", Evidence: vEvidence(vStart+5, "x", map[string]string{"amount": "1"})}
	if _, err := g.opStore.CommitVerificationCandidates(datastore.RecoveryRange{Chain: chainN3, From: vStart, To: vStart + 5, ToHash: "x", VerifiedPaths: datastore.BaseRecoveryPaths(chainN3), LocatedBy: "test"},
		datastore.RecoveryBatch{UnresolvedClaims: []datastore.UnresolvedN3TokenClaim{claim}}); err != nil {
		t.Fatal(err)
	}
	// Its block still holds the claim without a pair: refetched a bounded
	// number of times, then reported, never concluded.
	g.chain.blocks[vStart+5] = fakeBlock{unresolved: []datastore.UnresolvedN3TokenClaim{claim}}
	st = g.run()
	if st.Phase != "blocked" || st.UnresolvedClaims != 1 || g.manifest().Reconciliation != nil || len(st.Gaps) != 1 ||
		st.Gaps[0].Status != datastore.GapNotFound || st.Gaps[0].Attempts != maxKnownBlockAttempts || len(g.chain.scans) != maxKnownBlockAttempts {
		t.Fatalf("unresolved claim: %+v scans %v", st, g.chain.scans)
	}
}

// The endpoint must serve the recovered chain: the manifest's target hash.
func TestN3VerifyRefusesAnotherChain(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 10: nativeDeposit(1, vStart+10)}, nil)
	f.chain.hashes = map[uint64]string{vTarget: "other"}
	if _, err := f.v.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "wrong chain") {
		t.Fatalf("err: %v", err)
	}
}

// Contract state is compared only once live indexing has reached it.
func TestN3VerifyWaitsForLiveCheckpoint(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 10: nativeDeposit(1, vStart+10)}, nil)
	f.chain.height = vLive + 5
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := f.v.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err: %v", err)
	}
	if st, _ := f.opStore.GetVerificationState(); st.Phase != "waiting" || f.manifest().Reconciliation != nil {
		t.Fatalf("state: %+v", st)
	}
}

func TestStorageNonce(t *testing.T) {
	for key, want := range map[string]uint64{"\x0b": 0, "\x0b\x01": 1, "\x0b\x80\x00": 128, "\x0b\x00\x01": 256} {
		if n, err := storageNonce([]byte(key), []byte{0x0b}); err != nil || n != want {
			t.Fatalf("%x: %d %v", key, n, err)
		}
	}
	if _, err := storageNonce([]byte{0x0b, 0x80}, []byte{0x0b}); err == nil {
		t.Fatal("negative key accepted")
	}
}

// Preflight reads nonces at one block and measures the decode rate over
// recent blocks, committing nothing.
func TestN3VerifyPreflight(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 10: nativeDeposit(1, vStart+10)}, nil)
	f.v.mainnet = func(context.Context) (uint32, error) { return mainnetN3Network, nil }
	before, _ := f.opStore.GetRecoveryManifest(chainN3)
	p, err := f.v.Preflight(context.Background(), &Recoverer{}, 120)
	if err != nil {
		t.Fatal(err)
	}
	if p.Anchor.Height != vLive || p.Nonces["nativeDepositNonce"] != 1 || p.SampleFrom != vLive-119 || len(f.chain.scans) != 3 || p.BlocksPerSecond <= 0 || p.EventFilter == "ok" {
		t.Fatalf("preflight: %+v scans %v", p, f.chain.scans)
	}
	if after, _ := f.opStore.GetRecoveryManifest(chainN3); !slices.Equal(after.UnverifiedRanges, before.UnverifiedRanges) {
		t.Fatal("preflight changed the manifest")
	}
	if _, err := f.opStore.GetVerificationState(); !errors.Is(err, datastore.ErrNotFound) {
		t.Fatal("preflight wrote verification state")
	}
}

// The chain head moves every round: gaps keep their identity, first bound,
// candidate attempt and scan cursor, so a gap the filter misses is scanned
// once, resumes after an interruption, and the run ends.
func TestN3VerifyAdvancingHead(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 10: nativeDeposit(1, vStart+10)},
		map[uint64]fakeBlock{vStart + 150: nativeDeposit(2, vStart+150)})
	f.chain.locator = true
	delete(f.chain.blocks, vStart+150) // the filter does not list it; scans find it
	f.v.opts.BudgetBlocks = 100_000
	live := vLive
	advance := func() {
		f.chain.height++
		live++
		if err := f.store.SaveIndexerState(&types.IndexerState{Chain: chainN3, LastBlockHeight: live}); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	f.chain.onScan = func(from, to uint64) error {
		calls++
		advance()
		f.chain.blocks[vStart+150] = nativeDeposit(2, vStart+150)
		if calls == 2 {
			return errors.New("connection reset")
		}
		return nil
	}
	if _, err := f.v.Run(context.Background()); err == nil {
		t.Fatal("interrupted run reported success")
	}
	advance()
	st := f.run()
	if st.Phase != "complete" || f.chain.fetches > 1 || st.Round > 4 {
		t.Fatalf("state: %+v fetches %d", st, f.chain.fetches)
	}
	// The resumed scan started at the saved cursor, not at the bracket start.
	if f.chain.scans[1][0] != f.chain.scans[0][1]+1 {
		t.Fatalf("scans: %v", f.chain.scans)
	}
	// It stopped once nonce 2 was stored, not at the moving head.
	if last := f.chain.scans[len(f.chain.scans)-1]; last[1] > vStart+150+f.v.opts.Batch {
		t.Fatalf("scanned past the found nonce: %v", f.chain.scans)
	}
}

// A claim stored after the storage read is not a contradiction.
func TestN3VerifyLaterClaimIsNotContradiction(t *testing.T) {
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 30: nativeRelay(1, vStart+30, datastore.FactClaimable)}, nil)
	f.chain.storage[string([]byte{0x0b})] = [][]byte{{1}}
	f.chain.height = vLive - 5
	// Live indexing stores a claim at a block after the reads began.
	f.chain.onFindStorage = func() {
		if err := f.opStore.ApplyLifecycleObservations(nativeClaim(1, vLive).obs); err != nil {
			t.Fatal(err)
		}
	}
	if st := f.run(); st.Phase != "complete" || st.OpenClaimables != 1 {
		t.Fatalf("state: %+v", st)
	}
}

// The token claimable prefix is the stored key layout: 0x1b, then the N3
// token's 20 bytes as the VM holds them (GAS, a known script hash).
func TestClaimablePrefix(t *testing.T) {
	p, err := claimablePrefix(datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, DestinationToken: "d2a4cff31913016155e38e474a2c06d08be276cf"})
	if err != nil || fmt.Sprintf("%x", p) != "1bcf76e28bd0062c4a478ee35561011319f3cfa4d2" {
		t.Fatalf("%x %v", p, err)
	}
	if p, _ := claimablePrefix(datastore.OperationIdentity{BridgeType: types.BridgeTypeNative}); fmt.Sprintf("%x", p) != "0b" {
		t.Fatalf("native: %x", p)
	}
}

// Real MessageBridge 1.0.0 results (captured from a mainnet node): an
// executed message is an Array whose executed field is Integer 1, and a
// message without executable state faults with "Executable state not found".
func TestN3VerifyMainnetExecutableState(t *testing.T) {
	raw, err := os.ReadFile("../monitor/testdata/n3_mainnet_pause_getters.json")
	if err != nil {
		t.Fatal(err)
	}
	var capture struct {
		Nodes map[string]struct {
			Invocations map[string]result.Invoke `json:"invocations"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(raw, &capture); err != nil {
		t.Fatal(err)
	}
	inv := capture.Nodes["neogo"].Invocations
	notExecutable, executed := inv["message.getExecutableState(1)"], inv["message.getExecutableState(2)"]
	if notExecutable.State != vmstate.Fault.String() || len(executed.Stack) != 1 || executed.Stack[0].Type() != stackitem.ArrayT {
		t.Fatalf("fixture: %+v %+v", notExecutable, executed)
	}
	f := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 50: messageRelay(1, vStart+50), vStart + 60: messageRelay(2, vStart+60)}, nil)
	f.chain.execResults = map[uint64]*result.Invoke{1: &notExecutable, 2: &executed}
	st := f.run()
	if st.Phase != "blocked" || st.PendingExecutions != 0 || len(st.Gaps) != 1 || st.Gaps[0].Kind != datastore.GapExecution || st.Gaps[0].Identity.Nonce != 2 {
		t.Fatalf("state: %+v", st)
	}

	// Any other executed value is not a boolean: the round fails, nothing concludes.
	bad := executed
	fields := slices.Clone(executed.Stack[0].Value().([]stackitem.Item))
	fields[0] = stackitem.Make(2)
	bad.Stack = []stackitem.Item{stackitem.NewArray(fields)}
	g := newVerifyFixture(t, map[uint64]fakeBlock{vStart + 60: messageRelay(1, vStart+60)}, nil)
	g.chain.execResults = map[uint64]*result.Invoke{1: &bad}
	if _, err := g.v.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "not a boolean") || g.manifest().Reconciliation != nil {
		t.Fatalf("malformed executed: %v", err)
	}
}
