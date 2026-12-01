package indexer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	"github.com/bane-labs/bridge-indexer-backend/pkg/n3"
)

// N3 verification (#46): reconcile the evidence of a located N3 recovery
// against the bridge contracts' state and resolve the gaps from original
// block data. See docs/operation-lifecycle.md ("Verifying located N3
// ranges") for what each check proves.

// n3StateReader reads current N3 chain and contract state from one node.
type n3StateReader interface {
	Height(ctx context.Context) (uint64, error)
	BlockHash(ctx context.Context, height uint64) (string, error)
	Invoke(ctx context.Context, contract util.Uint160, method string, params ...smartcontract.Parameter) (*result.Invoke, error)
	FindStorage(ctx context.Context, contract util.Uint160, prefix []byte) ([]result.KeyValue, error)
}

// gapScanner fetches and decodes N3 blocks with the live decoders.
type gapScanner interface {
	// Scan decodes every block of [from, to].
	Scan(ctx context.Context, from, to uint64) (datastore.RecoveryRange, datastore.RecoveryBatch, error)
	// Candidates asks the event filter for blocks of [from, to] with bridge
	// notifications; ok is false without a usable filter.
	Candidates(ctx context.Context, from, to uint64) (heights []uint32, ok bool)
	// Fetch decodes the listed blocks of [from, to].
	Fetch(ctx context.Context, from, to uint64, heights []uint32) (datastore.RecoveryRange, datastore.RecoveryBatch, error)
}

// N3VerifyOptions bounds a verification run.
type N3VerifyOptions struct {
	// BudgetBlocks caps the blocks fully scanned over the whole run
	// (persisted); 0 allows only known-block fetches and located candidates.
	BudgetBlocks uint64
	Batch        uint64        // blocks per committed full-scan batch (default 100)
	Poll         time.Duration // wait between live checkpoint checks (default 5s)
	StuckAfter   func(types.BridgeType) time.Duration
}

// N3Verifier runs the verification rounds. It never writes the live
// checkpoint or the recovery watermark.
type N3Verifier struct {
	opStore   *datastore.OperationStore
	store     *datastore.Store
	reader    n3StateReader
	scanner   gapScanner
	bridge    util.Uint160
	message   util.Uint160
	contracts []string
	network   uint32
	mainnet   func(context.Context) (uint32, error) // refuses another network
	opts      N3VerifyOptions
	logger    *slog.Logger
	now       func() time.Time
}

// NewN3Verifier builds a verifier on one N3 node (state reads must come from
// a single node to be consistent) and the recoverer that decodes its blocks.
func NewN3Verifier(client *n3.Client, rec *Recoverer, store *datastore.Store, opStore *datastore.OperationStore, opts N3VerifyOptions, logger *slog.Logger) (*N3Verifier, error) {
	if rec.n3 == nil {
		return nil, errors.New("N3 verification needs an N3 recoverer")
	}
	v := &N3Verifier{opStore: opStore, store: store, reader: n3ClientReader{client}, scanner: recovererScanner{rec},
		bridge: rec.n3.processor.neoXBridge, message: rec.n3.processor.messageBridge, contracts: rec.contracts, opts: opts, logger: logger, now: time.Now,
		mainnet: func(ctx context.Context) (uint32, error) {
			if err := rec.requireMainnet(ctx); err != nil {
				return 0, PermanentError{err}
			}
			return rec.n3.network, nil
		}}
	return v.withDefaults(), nil
}

func (v *N3Verifier) withDefaults() *N3Verifier {
	if v.opts.Batch == 0 {
		v.opts.Batch = 100
	}
	if v.opts.Poll == 0 {
		v.opts.Poll = 5 * time.Second
	}
	if v.now == nil {
		v.now = time.Now
	}
	return v
}

// Run executes rounds until the reconciliation is concluded, the run is
// blocked (gaps left that its budget cannot resolve), or ctx ends. Progress
// is persisted after every step; a new Run resumes it.
func (v *N3Verifier) Run(ctx context.Context) (*datastore.VerificationState, error) {
	st, err := v.opStore.GetVerificationState()
	if errors.Is(err, datastore.ErrNotFound) {
		st = &datastore.VerificationState{Started: v.now().UTC()}
	} else if err != nil {
		return nil, err
	}
	st.BudgetBlocks = v.opts.BudgetBlocks
	if v.mainnet != nil {
		if v.network, err = v.mainnet(ctx); err != nil {
			return st, err
		}
	}
	m, err := v.opStore.GetRecoveryManifest(chainN3)
	if err != nil {
		return st, fmt.Errorf("N3 recovery manifest: %w", err)
	}
	if !slices.Equal(m.WatchedContracts, v.contracts) {
		return st, v.fail(st, fmt.Errorf("configured contracts %v differ from manifest %v", v.contracts, m.WatchedContracts))
	}
	// The manifest's captured target binds this node to the recovered chain.
	if hash, err := v.reader.BlockHash(ctx, m.TargetHeight); err != nil {
		return st, fmt.Errorf("N3 block %d: %w", m.TargetHeight, err)
	} else if !strings.EqualFold(strings.TrimPrefix(hash, "0x"), strings.TrimPrefix(m.TargetHash, "0x")) {
		return st, v.fail(st, fmt.Errorf("N3 block %d hash %s differs from the manifest's %s: wrong chain or endpoint", m.TargetHeight, hash, m.TargetHash))
	}
	for ctx.Err() == nil {
		if m, err = v.opStore.GetRecoveryManifest(chainN3); err != nil {
			return st, err
		}
		if m.Reconciliation != nil {
			st.Phase, st.Message = "complete", fmt.Sprintf("reconciled at %d", m.Reconciliation.Anchor.Height)
			return st, v.opStore.SaveVerificationState(st)
		}
		progressed, err := v.round(ctx, st, m)
		if err != nil {
			if errors.As(err, new(PermanentError)) {
				return st, v.fail(st, err)
			}
			st.LastError = err.Error()
			_ = v.opStore.SaveVerificationState(st)
			return st, err
		}
		st.LastError = ""
		if st.Phase == "complete" || !progressed {
			if st.Phase != "complete" {
				st.Phase = "blocked"
			}
			if v.logger != nil {
				v.logger.Info("N3 verification", "phase", st.Phase, "message", st.Message)
			}
			return st, v.opStore.SaveVerificationState(st)
		}
	}
	return st, ctx.Err()
}

// fail records a permanent failure; the worker stops on it.
func (v *N3Verifier) fail(st *datastore.VerificationState, err error) error {
	var p PermanentError
	if !errors.As(err, &p) {
		err = PermanentError{err}
	}
	st.LastError = err.Error()
	v.step(st, "failed", err.Error())
	return err
}

func (v *N3Verifier) step(st *datastore.VerificationState, phase, msg string) {
	st.Phase, st.Message = phase, msg
	if err := v.opStore.SaveVerificationState(st); err != nil && v.logger != nil {
		v.logger.Warn("Saving verification progress failed", "error", err)
	}
	if v.logger != nil {
		v.logger.Info("N3 verification", "phase", phase, "round", st.Round, "message", msg)
	}
}

// round anchors, reconciles and resolves; progressed reports new evidence
// or scanned blocks, which warrants another round.
func (v *N3Verifier) round(ctx context.Context, st *datastore.VerificationState, m *datastore.RecoveryManifest) (bool, error) {
	st.Round++
	v.step(st, "anchoring", "reading contract nonces")
	anchor, nonces, err := v.anchor(ctx)
	if err != nil {
		return false, err
	}
	st.Anchor = anchor
	if err := v.waitLive(ctx, st, anchor.Through); err != nil {
		return false, err
	}
	v.step(st, "reconciling", fmt.Sprintf("against contract state at %d", anchor.Height))
	seqs, gaps, sparse, err := v.reconcile(anchor, nonces)
	if err != nil {
		return false, err
	}
	stateAt, sparseGaps, open, pending, err := v.checkSparse(ctx, st, sparse)
	if err != nil {
		return false, err
	}
	st.Sequences, st.StateAt, st.OpenClaimables, st.PendingExecutions = seqs, stateAt, open, pending
	claims, err := v.store.ListUnresolvedN3TokenClaims()
	if err != nil {
		return false, err
	}
	st.UnresolvedClaims = len(claims)
	for _, c := range claims {
		// Refetching the claim's block pairs it once its claimable is stored.
		gaps = append(gaps, datastore.VerificationGap{Kind: datastore.GapKnownBlock, Sequence: unresolvedClaimsSequence, Missing: "verified claimable pair",
			Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionWithdrawal, Nonce: c.Nonce, DestinationToken: c.DestinationToken},
			From:     c.Evidence.BlockHeight, To: c.Evidence.BlockHeight})
	}
	gaps = mergeGapProgress(append(gaps, sparseGaps...), st.Gaps, evidenceMark(st))
	st.Gaps = gaps
	if len(gaps) == 0 && st.UnresolvedClaims == 0 && sequencesComplete(seqs) {
		if !m.Contiguous() {
			v.step(st, "blocked", "evidence is complete, but the recovery replay is not contiguous through its target")
			return false, nil
		}
		res := datastore.ReconciliationResult{Anchor: *anchor, StateAt: *stateAt, Sequences: seqs, At: v.now().UTC()}
		if _, err := v.opStore.ConcludeN3Reconciliation(res); err != nil {
			return false, fmt.Errorf("conclude: %w", err)
		}
		v.step(st, "complete", fmt.Sprintf("reconciled at %d; run 'recover handoff --chain neo_n3' to publish", anchor.Height))
		return false, nil
	}
	progressed, err := v.resolve(ctx, st)
	if err == nil && !progressed {
		var incomplete []string
		for _, s := range seqs {
			if !s.Done() {
				incomplete = append(incomplete, fmt.Sprintf("%s (%d of %d, pairs %v, inconsistent %d)", s.Name, s.Complete, s.ContractNonce, s.Pairs, s.Inconsistent))
			}
		}
		open := 0
		for _, g := range gaps {
			if g.Status != datastore.GapNotFound {
				open++
			}
		}
		st.Message = fmt.Sprintf("blocked: %d gaps over budget or open, %d not found, %d unresolved N3 claims; incomplete sequences: %s",
			open, len(gaps)-open, st.UnresolvedClaims, strings.Join(incomplete, "; "))
	}
	return progressed, err
}

func sequencesComplete(seqs []datastore.VerificationSequence) bool {
	for _, s := range seqs {
		if !s.Done() {
			return false
		}
	}
	return true
}

// waitLive waits until the live N3 checkpoint reaches height, so every
// event through it is in the database before it is compared.
func (v *N3Verifier) waitLive(ctx context.Context, st *datastore.VerificationState, height uint64) error {
	for waited := false; ; waited = true {
		live, err := v.store.GetIndexerState(chainN3)
		if err == nil && live.LastBlockHeight >= height {
			return nil
		}
		if err != nil && !errors.Is(err, datastore.ErrNotFound) {
			return err
		}
		if !waited {
			v.step(st, "waiting", fmt.Sprintf("for the live checkpoint to reach %d", height))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(v.opts.Poll):
		}
	}
}

// contractNonces are the bridge nonces at the anchor.
type contractNonces struct {
	nativeDeposit, nativeWithdrawal, messageDeposit, messageWithdrawal uint64
	tokenDeposit, tokenWithdrawal                                      map[string]uint64 // by N3 token (LE hex)
}

// rangedRead runs read between two chain heights h0 <= h1. Bridge nonces
// only grow, claimables are only deleted and executions only set, so what
// read sees holds at h0 and is in blocks at or below h1: no single-block
// snapshot is needed, however long the reads take.
func (v *N3Verifier) rangedRead(ctx context.Context, read func() error) (*datastore.VerificationAnchor, error) {
	before, err := v.reader.Height(ctx)
	if err != nil {
		return nil, err
	}
	if err := read(); err != nil {
		return nil, err
	}
	after, err := v.reader.Height(ctx)
	if err != nil {
		return nil, err
	}
	if after < before {
		return nil, fmt.Errorf("the N3 node's height went back from %d to %d", before, after)
	}
	hash, err := v.reader.BlockHash(ctx, before)
	if err != nil {
		return nil, err
	}
	return &datastore.VerificationAnchor{Network: v.network, Height: before, Hash: hash, Through: after, Contracts: v.contracts, ReadAt: v.now().UTC()}, nil
}

func (v *N3Verifier) anchor(ctx context.Context) (*datastore.VerificationAnchor, contractNonces, error) {
	var n contractNonces
	a, err := v.rangedRead(ctx, func() error {
		n = contractNonces{tokenDeposit: map[string]uint64{}, tokenWithdrawal: map[string]uint64{}}
		for _, c := range []struct {
			contract util.Uint160
			method   string
			dst      *uint64
		}{{v.bridge, "nativeDepositNonce", &n.nativeDeposit}, {v.bridge, "nativeWithdrawalNonce", &n.nativeWithdrawal},
			{v.message, "neoToEvmNonce", &n.messageDeposit}, {v.message, "evmToNeoNonce", &n.messageWithdrawal}} {
			val, err := v.integer(ctx, c.contract, c.method)
			if err != nil {
				return err
			}
			*c.dst = val
		}
		tokens, err := v.registeredTokens(ctx)
		if err != nil {
			return err
		}
		for _, t := range tokens {
			p := smartcontract.Parameter{Type: smartcontract.Hash160Type, Value: t}
			if n.tokenDeposit[t.StringLE()], err = v.integer(ctx, v.bridge, "tokenDepositNonce", p); err != nil {
				return err
			}
			if n.tokenWithdrawal[t.StringLE()], err = v.integer(ctx, v.bridge, "tokenWithdrawalNonce", p); err != nil {
				return err
			}
		}
		return nil
	})
	return a, n, err
}

func (v *N3Verifier) stack(ctx context.Context, contract util.Uint160, method string, params ...smartcontract.Parameter) (stackitem.Item, error) {
	res, err := v.reader.Invoke(ctx, contract, method, params...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", method, err)
	}
	if res.State != vmstate.Halt.String() || len(res.Stack) != 1 {
		return nil, fmt.Errorf("%s: state %s, %d results %s", method, res.State, len(res.Stack), res.FaultException)
	}
	return res.Stack[0], nil
}

func (v *N3Verifier) integer(ctx context.Context, contract util.Uint160, method string, params ...smartcontract.Parameter) (uint64, error) {
	item, err := v.stack(ctx, contract, method, params...)
	if err != nil {
		return 0, err
	}
	i, err := item.TryInteger()
	if err != nil || i.Sign() < 0 || !i.IsUint64() {
		return 0, fmt.Errorf("%s: not a nonce: %v", method, err)
	}
	return i.Uint64(), nil
}

func (v *N3Verifier) registeredTokens(ctx context.Context) ([]util.Uint160, error) {
	item, err := v.stack(ctx, v.bridge, "getRegisteredTokens")
	if err != nil {
		return nil, err
	}
	items, ok := item.Value().([]stackitem.Item)
	if !ok {
		return nil, errors.New("getRegisteredTokens: not an array")
	}
	out := make([]util.Uint160, 0, len(items))
	for _, it := range items {
		b, err := it.TryBytes()
		if err != nil || len(b) != 20 {
			return nil, errors.New("getRegisteredTokens: invalid token hash")
		}
		h, err := util.Uint160DecodeBytesBE(b)
		if err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, nil
}

// sparseCheck is a fact contract state must confirm: a claimable without a
// claim, or an executable message without an execution.
type sparseCheck struct {
	id       datastore.OperationIdentity
	kind     string // datastore.GapClaim or datastore.GapExecution
	from     uint64 // its claimable or settlement block
	sequence string
	// typeUnknown: the message type is not stored; a contract answer that
	// it has no executable state means it is not executable.
	typeUnknown bool
}

// hasStore reports the per-message Store metadata in a message settlement
// (the N3 Store notification of the relay transaction).
func hasStore(e *datastore.LifecycleEvidence) bool {
	var p struct {
		Store map[string]string `json:"store"`
	}
	return json.Unmarshal(e.Payload, &p) == nil && p.Store["metadata"] != ""
}

type sequenceEntry struct {
	block    uint64
	complete bool   // every expected fact is present
	missing  string // facts missing from its known block
	id       datastore.OperationIdentity
}

// reconcile compares the database with the contract nonces at anchor.
func (v *N3Verifier) reconcile(anchor *datastore.VerificationAnchor, n contractNonces) ([]datastore.VerificationSequence, []datastore.VerificationGap, []sparseCheck, error) {
	var seqs []datastore.VerificationSequence
	var gaps []datastore.VerificationGap
	var sparse []sparseCheck
	add := func(seq datastore.VerificationSequence, entries map[uint64]sequenceEntry, floor uint64) {
		gaps = append(gaps, denseGaps(&seq, entries, floor, anchor.Height, anchor.Through)...)
		seqs = append(seqs, seq)
	}

	// N3 source requests.
	for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeMessage, types.BridgeTypeToken} {
		ops, err := v.opStore.ListSourceOperations(bt, types.DirectionDeposit)
		if err != nil {
			return nil, nil, nil, err
		}
		var payloads map[uint64]bool
		if bt == types.BridgeTypeMessage {
			lcs, err := v.opStore.ListLifecycles(bt, types.DirectionDeposit)
			if err != nil {
				return nil, nil, nil, err
			}
			payloads = map[uint64]bool{}
			for _, l := range lcs {
				payloads[l.Identity.Nonce] = l.Lifecycle.MessagePayload != nil
			}
		}
		groups := map[string]map[uint64]sequenceEntry{}
		pairs := map[string]map[string]bool{}
		for _, op := range ops {
			if op.SourceChain != chainN3 {
				continue
			}
			key := ""
			if bt == types.BridgeTypeToken {
				key = n3TokenKey(strVal(op.TokenContract))
				if pairs[key] == nil {
					pairs[key] = map[string]bool{}
				}
				pairs[key][key+":"+n3TokenKey(strVal(op.DestTokenContract))] = true
			}
			if groups[key] == nil {
				groups[key] = map[uint64]sequenceEntry{}
			}
			e := sequenceEntry{block: op.SourceBlockHeight, complete: true, id: datastore.OperationIdentity{BridgeType: bt, Direction: types.DirectionDeposit, Nonce: op.Nonce}}
			if payloads != nil && !payloads[op.Nonce] {
				e.complete, e.missing = false, "message payload"
			}
			groups[key][op.Nonce] = e
		}
		switch bt {
		case types.BridgeTypeNative:
			add(datastore.VerificationSequence{Name: "native/deposit", BridgeType: bt, Direction: types.DirectionDeposit, ContractNonce: n.nativeDeposit}, groups[""], n3BridgeDeployedAt)
		case types.BridgeTypeMessage:
			add(datastore.VerificationSequence{Name: "message/deposit", BridgeType: bt, Direction: types.DirectionDeposit, ContractNonce: n.messageDeposit}, groups[""], n3MessageBridgeDeployedAt)
		default:
			for _, tok := range sortedKeys(n.tokenDeposit, groups) {
				add(datastore.VerificationSequence{Name: "token/deposit/" + tok, BridgeType: bt, Direction: types.DirectionDeposit, N3Token: tok,
					ContractNonce: n.tokenDeposit[tok], Pairs: sortedSet(pairs[tok])}, groups[tok], n3BridgeDeployedAt)
			}
		}
	}

	// Neo X to N3 relays received on N3.
	for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeMessage, types.BridgeTypeToken} {
		lcs, err := v.opStore.ListLifecycles(bt, types.DirectionWithdrawal)
		if err != nil {
			return nil, nil, nil, err
		}
		groups := map[string]map[uint64]sequenceEntry{}
		pairs := map[string]map[string]bool{}
		for _, s := range lcs {
			l := s.Lifecycle
			if l.Settlement == nil || l.Settlement.Chain != chainN3 {
				continue
			}
			key := ""
			if bt == types.BridgeTypeToken {
				key = n3TokenKey(s.Identity.DestinationToken)
				if pairs[key] == nil {
					pairs[key] = map[string]bool{}
				}
				pairs[key][n3TokenKey(s.Identity.SourceToken)+":"+key] = true
			}
			if groups[key] == nil {
				groups[key] = map[uint64]sequenceEntry{}
			}
			e := sequenceEntry{block: l.Settlement.BlockHeight, complete: true, id: s.Identity}
			switch {
			case bt == types.BridgeTypeMessage && !hasStore(l.Settlement):
				e.complete, e.missing = false, "message Store"
			case bt != types.BridgeTypeMessage && l.Distribution == nil && l.Claimable == nil:
				e.complete, e.missing = false, "distribution or claimable"
			case l.Claimable != nil && l.Claim == nil:
				sparse = append(sparse, sparseCheck{id: s.Identity, kind: datastore.GapClaim, from: l.Claimable.BlockHeight, sequence: sequenceName(bt, key)})
			case bt == types.BridgeTypeMessage && l.Execution == nil && (l.MessageType == nil || *l.MessageType == "execute"):
				// An unknown type (from Neo X) is settled by the contract.
				sparse = append(sparse, sparseCheck{id: s.Identity, kind: datastore.GapExecution, from: l.Settlement.BlockHeight, sequence: sequenceName(bt, key), typeUnknown: l.MessageType == nil})
			}
			groups[key][s.Identity.Nonce] = e
		}
		switch bt {
		case types.BridgeTypeNative:
			add(datastore.VerificationSequence{Name: "native/withdrawal", BridgeType: bt, Direction: types.DirectionWithdrawal, ContractNonce: n.nativeWithdrawal}, groups[""], n3BridgeDeployedAt)
		case types.BridgeTypeMessage:
			add(datastore.VerificationSequence{Name: "message/withdrawal", BridgeType: bt, Direction: types.DirectionWithdrawal, ContractNonce: n.messageWithdrawal}, groups[""], n3MessageBridgeDeployedAt)
		default:
			for _, tok := range sortedKeys(n.tokenWithdrawal, groups) {
				add(datastore.VerificationSequence{Name: "token/withdrawal/" + tok, BridgeType: bt, Direction: types.DirectionWithdrawal, N3Token: tok,
					ContractNonce: n.tokenWithdrawal[tok], Pairs: sortedSet(pairs[tok])}, groups[tok], n3BridgeDeployedAt)
			}
		}
	}
	// Sparse checks apply to nonces the anchor covers.
	sparse = slices.DeleteFunc(sparse, func(c sparseCheck) bool {
		for _, s := range seqs {
			if s.Name == c.sequence {
				return c.id.Nonce > s.ContractNonce
			}
		}
		return true
	})
	return seqs, gaps, sparse, nil
}

func sequenceName(bt types.BridgeType, token string) string {
	if bt == types.BridgeTypeToken {
		return "token/withdrawal/" + token
	}
	return string(bt) + "/withdrawal"
}

// denseGaps fills seq.Complete and returns the gaps of nonces 1 through
// seq.ContractNonce (read between blocks from and through): runs of missing
// nonces, bracketed by their nearest stored neighbours' blocks (the
// deployment block and through at the ends), and stored nonces whose known
// block lacks facts. A stored nonce beyond the contract's at a block at or
// below from contradicts the contract (counted, not refetched).
func denseGaps(seq *datastore.VerificationSequence, entries map[uint64]sequenceEntry, floor, from, through uint64) []datastore.VerificationGap {
	var gaps []datastore.VerificationGap
	for nonce, e := range entries {
		if nonce > seq.ContractNonce && e.block <= from {
			seq.Inconsistent++
		}
	}
	for k := uint64(1); k <= seq.ContractNonce; k++ {
		e, ok := entries[k]
		if ok {
			if e.complete {
				seq.Complete++
			} else {
				gaps = append(gaps, datastore.VerificationGap{Kind: datastore.GapKnownBlock, Sequence: seq.Name, Identity: e.id, Missing: e.missing, From: e.block, To: e.block})
			}
			continue
		}
		end := k
		for end < seq.ContractNonce {
			if _, ok := entries[end+1]; ok {
				break
			}
			end++
		}
		lo, hi := floor, through
		for j := k - 1; j >= 1; j-- {
			if p, ok := entries[j]; ok {
				lo = p.block
				break
			}
		}
		if n, ok := entries[end+1]; ok && end < seq.ContractNonce {
			hi = n.block
		}
		gaps = append(gaps, datastore.VerificationGap{Kind: datastore.GapMissingNonce, Sequence: seq.Name, ToNonce: end,
			Identity: datastore.OperationIdentity{BridgeType: seq.BridgeType, Direction: seq.Direction, Nonce: k}, Missing: fmt.Sprintf("nonces %d-%d", k, end), From: lo, To: hi})
		k = end
	}
	return gaps
}

// checkSparse confirms open claimables and pending executions from contract
// storage read at one block (at or after the anchor); the database is
// compared again once the live checkpoint has reached that block.
func (v *N3Verifier) checkSparse(ctx context.Context, st *datastore.VerificationState, checks []sparseCheck) (*datastore.VerificationAnchor, []datastore.VerificationGap, int, int, error) {
	claimable := map[string]map[uint64]bool{} // prefix -> nonces in storage
	executed, notExecutable := map[uint64]bool{}, map[uint64]bool{}
	at, err := v.rangedRead(ctx, func() error {
		clear(claimable)
		clear(executed)
		clear(notExecutable)
		for _, c := range checks {
			if c.kind == datastore.GapClaim {
				prefix, err := claimablePrefix(c.id)
				if err != nil {
					return err
				}
				if claimable[string(prefix)] != nil {
					continue
				}
				items, err := v.reader.FindStorage(ctx, v.bridge, prefix)
				if err != nil {
					return fmt.Errorf("claimable storage: %w", err)
				}
				set := map[uint64]bool{}
				for _, it := range items {
					n, err := storageNonce(it.Key, prefix)
					if err != nil {
						return err
					}
					set[n] = true
				}
				claimable[string(prefix)] = set
				continue
			}
			res, err := v.reader.Invoke(ctx, v.message, "getExecutableState", smartcontract.Parameter{Type: smartcontract.IntegerType, Value: new(big.Int).SetUint64(c.id.Nonce)})
			if err != nil {
				return fmt.Errorf("getExecutableState(%d): %w", c.id.Nonce, err)
			}
			if c.typeUnknown && res.State == vmstate.Fault.String() && strings.Contains(res.FaultException, "Executable state not found") {
				notExecutable[c.id.Nonce] = true
				continue
			}
			if res.State != vmstate.Halt.String() || len(res.Stack) != 1 {
				return fmt.Errorf("getExecutableState(%d): state %s %s", c.id.Nonce, res.State, res.FaultException)
			}
			item := res.Stack[0]
			// ExecutableState(executed, expirationTime), an Array whose
			// executed field the deployed contract holds as Integer 0 or 1.
			fields, ok := n3.Fields(item, 2)
			if !ok {
				return fmt.Errorf("getExecutableState(%d): not an executable state", c.id.Nonce)
			}
			done, ok := n3.Bool(fields[0])
			if !ok {
				return fmt.Errorf("getExecutableState(%d): executed is not a boolean", c.id.Nonce)
			}
			executed[c.id.Nonce] = done
		}
		return nil
	})
	if err != nil {
		return nil, nil, 0, 0, err
	}
	if err := v.waitLive(ctx, st, at.Through); err != nil {
		return nil, nil, 0, 0, err
	}
	var gaps []datastore.VerificationGap
	open, pending := 0, 0
	for _, c := range checks {
		l, err := v.opStore.GetLifecycle(c.id)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		if c.kind == datastore.GapClaim {
			prefix, _ := claimablePrefix(c.id)
			switch inStorage := claimable[string(prefix)][c.id.Nonce]; {
			case inStorage && l.Claim != nil && l.Claim.BlockHeight <= at.Height:
				return nil, nil, 0, 0, fmt.Errorf("%s nonce %d: claim evidence stored, but the claimable is still in contract storage", c.sequence, c.id.Nonce)
			case inStorage:
				open++ // unclaimed at at.Height (a later claim may be stored already)
			case l.Claim == nil:
				gaps = append(gaps, datastore.VerificationGap{Kind: datastore.GapClaim, Sequence: c.sequence, Identity: c.id, Missing: "claim", From: c.from, To: at.Through})
			}
			continue
		}
		switch {
		case notExecutable[c.id.Nonce]:
		case !executed[c.id.Nonce]:
			pending++
		case l.Execution == nil:
			gaps = append(gaps, datastore.VerificationGap{Kind: datastore.GapExecution, Sequence: c.sequence, Identity: c.id, Missing: "execution", From: c.from, To: at.Through})
		}
	}
	return at, gaps, open, pending, nil
}

// claimablePrefix is the N3 Bridge storage prefix of an asset withdrawal's
// claimables: 0x0b (native) or 0x1b || N3 token (token), keyed by nonce.
func claimablePrefix(id datastore.OperationIdentity) ([]byte, error) {
	if id.BridgeType == types.BridgeTypeNative {
		return []byte{0x0b}, nil
	}
	h, err := util.Uint160DecodeStringLE(n3TokenKey(id.DestinationToken))
	if err != nil {
		return nil, fmt.Errorf("token %q: %w", id.DestinationToken, err)
	}
	return append([]byte{0x1b}, h.BytesBE()...), nil
}

// storageNonce decodes a StorageMap integer key (little-endian two's
// complement, as the NeoVM serializes integers) after prefix.
func storageNonce(key, prefix []byte) (uint64, error) {
	if len(key) < len(prefix) || string(key[:len(prefix)]) != string(prefix) {
		return 0, fmt.Errorf("storage key %x outside prefix %x", key, prefix)
	}
	b := slices.Clone(key[len(prefix):])
	slices.Reverse(b)
	n := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 || !n.IsUint64() {
		return 0, fmt.Errorf("storage key %x: not a nonce", key)
	}
	return n.Uint64(), nil
}

const maxKnownBlockAttempts = 3

const unresolvedClaimsSequence = "unresolved_n3_claims"

// PermanentError stops the worker: retrying cannot help (another chain or
// contracts, or decoded evidence that conflicts with stored evidence).
type PermanentError struct{ Err error }

func (e PermanentError) Error() string { return e.Err.Error() }
func (e PermanentError) Unwrap() error { return e.Err }

func permanentIfConflict(err error) error {
	if strings.Contains(err.Error(), "conflicting") {
		return PermanentError{err}
	}
	return err
}

// gapID identifies a gap across rounds by what it misses and where its
// bracket starts. The end moves with the chain head at the ends of a
// sequence, so it is not part of it.
func gapID(g datastore.VerificationGap) string {
	return fmt.Sprintf("%s:%s:%d:%s:%d", g.Kind, g.Sequence, g.Identity.Nonce, g.Identity.DestinationToken, g.From)
}

// evidenceMark counts the blocks whose evidence was added by scans and
// candidate fetches (not by known-block refetches).
func evidenceMark(st *datastore.VerificationState) uint64 {
	return st.ScannedBlocks + st.CandidateBlocks
}

// mergeGapProgress carries each gap's progress over from the last round.
// A kept gap keeps its first end: a nonce at or below the contract's nonce
// then, or a claim or execution already visible then, lies at or below it.
func mergeGapProgress(gaps, previous []datastore.VerificationGap, mark uint64) []datastore.VerificationGap {
	prev := make(map[string]datastore.VerificationGap, len(previous))
	for _, p := range previous {
		prev[p.ID] = p
	}
	for i := range gaps {
		g := &gaps[i]
		g.ID, g.Status = gapID(*g), datastore.GapOpen
		p, ok := prev[g.ID]
		if !ok {
			continue
		}
		g.To = min(g.To, p.To)
		g.ScanNext, g.ScanParent, g.Located, g.Attempts, g.AttemptMark = p.ScanNext, p.ScanParent, p.Located, p.Attempts, p.AttemptMark
		switch {
		case g.Kind == datastore.GapKnownBlock:
			if p.AttemptMark != mark {
				g.Attempts = 0 // evidence added elsewhere may complete it now (a claim's pair)
			}
			g.ScanNext, g.ScanParent = 0, ""
			if g.Attempts >= maxKnownBlockAttempts {
				g.Status = datastore.GapNotFound
			}
		case p.Status == datastore.GapResolved || p.Status == datastore.GapNotFound:
			g.Status = datastore.GapNotFound // still missing after its bracket was scanned in full
		case p.Status == datastore.GapOverBudget || p.Status == datastore.GapScanning:
			g.Status = p.Status
		}
	}
	// Known blocks first (their facts may be prerequisites), then smaller
	// brackets; unresolved claims last, once their pairs may be stored.
	rank := func(g datastore.VerificationGap) int {
		switch {
		case g.Sequence == unresolvedClaimsSequence:
			return 2
		case g.Kind == datastore.GapKnownBlock:
			return 0
		}
		return 1
	}
	sort.SliceStable(gaps, func(i, j int) bool {
		if rank(gaps[i]) != rank(gaps[j]) {
			return rank(gaps[i]) < rank(gaps[j])
		}
		return gaps[i].To-gaps[i].From < gaps[j].To-gaps[j].From
	})
	return gaps
}

// resolve works the gaps: known blocks are refetched (outside the budget);
// others get the event filter's candidates once (positive evidence only),
// then a block-by-block scan within the remaining budget that stops as
// soon as the missing facts are stored.
func (v *N3Verifier) resolve(ctx context.Context, st *datastore.VerificationState) (bool, error) {
	progressed := false
	for i := range st.Gaps {
		g := &st.Gaps[i]
		if ctx.Err() != nil {
			return progressed, ctx.Err()
		}
		if g.Status == datastore.GapNotFound {
			continue
		}
		known := g.Kind == datastore.GapKnownBlock
		if known {
			g.Attempts++
			g.AttemptMark = evidenceMark(st)
			if err := v.scanGap(ctx, st, g, g.To); err != nil {
				return progressed, err
			}
			progressed = true
			continue
		}
		if !g.Located {
			heights, ok := v.scanner.Candidates(ctx, g.From, g.To)
			g.Located = ok // without a usable filter now, it is asked again next run
			if ok && len(heights) > 0 {
				v.step(st, "resolving", fmt.Sprintf("%s: fetching %d candidate blocks", g.ID, len(heights)))
				r, b, err := v.scanner.Fetch(ctx, g.From, g.To, heights)
				if err != nil {
					return progressed, err
				}
				res, err := v.opStore.CommitVerificationCandidates(r, v.stale(b))
				if err != nil {
					return progressed, permanentIfConflict(err)
				}
				st.CandidateBlocks += uint64(len(heights))
				st.Observations += uint64(len(b.Observations))
				st.InsertedOps += uint64(res.InsertedOperations)
				progressed = true
				continue // re-reconcile before scanning
			}
		}
		if g.ScanNext == 0 {
			g.ScanNext = g.From
		}
		if st.ScannedBlocks >= v.opts.BudgetBlocks {
			g.Status = datastore.GapOverBudget
			continue
		}
		limit := min(g.To, g.ScanNext+(v.opts.BudgetBlocks-st.ScannedBlocks)-1)
		g.Status = datastore.GapScanning
		if err := v.scanGap(ctx, st, g, limit); err != nil {
			return progressed, err
		}
		progressed = true
		switch filled, err := v.filled(*g); {
		case err != nil:
			return progressed, err
		case filled:
			g.Status = datastore.GapOpen // found: the next round drops it
		case g.ScanNext > g.To:
			g.Status = datastore.GapResolved
		default:
			g.Status = datastore.GapOverBudget
		}
	}
	v.step(st, "resolving", fmt.Sprintf("%d gaps worked", len(st.Gaps)))
	return progressed, nil
}

// scanGap scans [g.ScanNext, limit] block by block in committed batches,
// stopping early once the gap's facts are stored.
func (v *N3Verifier) scanGap(ctx context.Context, st *datastore.VerificationState, g *datastore.VerificationGap, limit uint64) error {
	if g.ScanNext == 0 {
		g.ScanNext = g.From
	}
	for g.ScanNext <= limit {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		to := min(limit, g.ScanNext+v.opts.Batch-1)
		started := v.now()
		r, b, err := v.scanner.Scan(ctx, g.ScanNext, to)
		if err != nil {
			return err
		}
		res, err := v.opStore.CommitVerificationScan(r, v.stale(b), g.ScanParent)
		if err != nil {
			return permanentIfConflict(err)
		}
		n := to - g.ScanNext + 1
		if g.Kind == datastore.GapKnownBlock {
			st.RefetchedBlocks += n
		} else {
			st.ScannedBlocks += n
			st.ScanSeconds += v.now().Sub(started).Seconds()
		}
		st.Observations += uint64(len(b.Observations))
		st.InsertedOps += uint64(res.InsertedOperations)
		g.ScanNext, g.ScanParent = to+1, r.ToHash
		v.step(st, "resolving", fmt.Sprintf("%s: scanned through %d of %d-%d", g.ID, to, g.From, g.To))
		if g.Kind != datastore.GapKnownBlock {
			if filled, err := v.filled(*g); err != nil || filled {
				return err
			}
		}
	}
	return nil
}

// filled reports that a gap's missing facts are now stored, where the
// identity is fully known (token nonces need their pair: scanned to the end).
func (v *N3Verifier) filled(g datastore.VerificationGap) (bool, error) {
	id := g.Identity
	if id.BridgeType == types.BridgeTypeToken && g.Kind == datastore.GapMissingNonce {
		return false, nil
	}
	last := max(g.ToNonce, id.Nonce)
	for k := id.Nonce; k <= last; k++ {
		id.Nonce = k
		if g.Kind == datastore.GapMissingNonce && id.Direction == types.DirectionDeposit {
			if _, err := v.opStore.GetOperation(id.BridgeType, id.Direction, k); errors.Is(err, datastore.ErrNotFound) {
				return false, nil
			} else if err != nil {
				return false, err
			}
			continue
		}
		l, err := v.opStore.GetLifecycle(id)
		if errors.Is(err, datastore.ErrNotFound) {
			return false, nil
		} else if err != nil {
			return false, err
		}
		switch g.Kind {
		case datastore.GapClaim:
			return l.Claim != nil, nil
		case datastore.GapExecution:
			return l.Execution != nil, nil
		}
		if l.Settlement == nil {
			return false, nil
		}
	}
	return true, nil
}

func (v *N3Verifier) stale(b datastore.RecoveryBatch) datastore.RecoveryBatch {
	if v.opts.StuckAfter != nil {
		now := v.now()
		b.StaleBefore = map[types.BridgeType]time.Time{}
		for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeToken, types.BridgeTypeMessage} {
			b.StaleBefore[bt] = now.Add(-v.opts.StuckAfter(bt))
		}
	}
	return b
}

func n3TokenKey(t string) string {
	return strings.ToLower(strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(t), "0x"), "0X"))
}

func strVal(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// sortedKeys lists the tokens the contract or the database knows.
func sortedKeys[V any](nonces map[string]uint64, stored map[string]V) []string {
	set := map[string]bool{}
	for k := range nonces {
		set[k] = true
	}
	for k := range stored {
		set[k] = true
	}
	return sortedSet(set)
}

func sortedSet(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// n3ClientReader reads state through an N3 client.
type n3ClientReader struct{ c *n3.Client }

func (r n3ClientReader) Height(ctx context.Context) (uint64, error) {
	n, err := r.c.GetBlockCount(ctx)
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, errors.New("empty N3 chain")
	}
	return uint64(n - 1), nil
}

func (r n3ClientReader) BlockHash(ctx context.Context, height uint64) (string, error) {
	if height > 1<<32-1 {
		return "", fmt.Errorf("N3 height %d out of range", height)
	}
	return r.c.GetBlockHash(ctx, uint32(height))
}

func (r n3ClientReader) Invoke(ctx context.Context, contract util.Uint160, method string, params ...smartcontract.Parameter) (*result.Invoke, error) {
	return r.c.InvokeFunction(ctx, contract, method, params)
}

func (r n3ClientReader) FindStorage(ctx context.Context, contract util.Uint160, prefix []byte) ([]result.KeyValue, error) {
	return r.c.FindStorage(ctx, contract, prefix)
}

// recovererScanner decodes blocks with a recoverer's live N3 decoder.
type recovererScanner struct{ r *Recoverer }

func (s recovererScanner) Scan(ctx context.Context, from, to uint64) (datastore.RecoveryRange, datastore.RecoveryBatch, error) {
	return s.r.replay(ctx, from, to)
}

func (s recovererScanner) Candidates(ctx context.Context, from, to uint64) ([]uint32, bool) {
	if s.r.filter == nil {
		return nil, false
	}
	heights, n, ok := s.r.locate(ctx, from, to, to-from+1)
	return heights, ok && n == to-from+1
}

func (s recovererScanner) Fetch(ctx context.Context, from, to uint64, heights []uint32) (datastore.RecoveryRange, datastore.RecoveryBatch, error) {
	return s.r.replayLocated(ctx, from, to, heights)
}

// N3VerifyPreflight is what the endpoint can do, measured without writing:
// the network, the contract nonces at one block, the event filter's positive
// control, and the full-scan decode rate over a sample of recent blocks.
type N3VerifyPreflight struct {
	Network         uint32                        `json:"network"`
	Anchor          *datastore.VerificationAnchor `json:"anchor"`
	Nonces          map[string]uint64             `json:"nonces"`
	EventFilter     string                        `json:"event_filter"` // ok, or why it is unusable
	SampleFrom      uint64                        `json:"sample_from"`
	SampleTo        uint64                        `json:"sample_to"`
	SampleSeconds   float64                       `json:"sample_seconds"`
	BlocksPerSecond float64                       `json:"blocks_per_second"`
}

// Preflight checks the endpoint and measures the scan rate over the sample
// blocks just below the chain head. It decodes but commits nothing.
func (v *N3Verifier) Preflight(ctx context.Context, rec *Recoverer, sample uint64) (*N3VerifyPreflight, error) {
	network, err := v.mainnet(ctx)
	if err != nil {
		return nil, err
	}
	v.network = network
	p := &N3VerifyPreflight{Network: network, Nonces: map[string]uint64{}}
	anchor, n, err := v.anchor(ctx)
	if err != nil {
		return nil, fmt.Errorf("contract nonces: %w", err)
	}
	p.Anchor = anchor
	p.Nonces["nativeDepositNonce"], p.Nonces["nativeWithdrawalNonce"] = n.nativeDeposit, n.nativeWithdrawal
	p.Nonces["neoToEvmNonce"], p.Nonces["evmToNeoNonce"] = n.messageDeposit, n.messageWithdrawal
	for t, x := range n.tokenDeposit {
		p.Nonces["tokenDepositNonce/"+t] = x
	}
	for t, x := range n.tokenWithdrawal {
		p.Nonces["tokenWithdrawalNonce/"+t] = x
	}
	p.EventFilter = "ok"
	if rec.filter == nil {
		p.EventFilter = "not served by this endpoint"
	} else if err := rec.filter.Verify(ctx, v.contracts); err != nil {
		p.EventFilter = "positive control failed: " + err.Error()
	}
	if sample > 0 && anchor.Height >= sample {
		p.SampleFrom, p.SampleTo = anchor.Height-sample+1, anchor.Height
		started := time.Now()
		for from := p.SampleFrom; from <= p.SampleTo; from += v.opts.Batch {
			if _, _, err := v.scanner.Scan(ctx, from, min(p.SampleTo, from+v.opts.Batch-1)); err != nil {
				return p, fmt.Errorf("sample scan: %w", err)
			}
		}
		p.SampleSeconds = time.Since(started).Seconds()
		p.BlocksPerSecond = float64(sample) / max(p.SampleSeconds, 1e-3)
	}
	return p, nil
}
