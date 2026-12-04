package indexer

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/big"
	"os"
	"strings"
	"testing"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	"github.com/bane-labs/bridge-indexer-backend/pkg/neox"
)

// mainnetTokenRegisterLogs reads docs/fixtures/neox-token-register.json:
// the real TokenRegister logs of NEO and NDMEME on the Neo X Bridge.
func mainnetTokenRegisterLogs(t *testing.T) []ethtypes.Log {
	t.Helper()
	raw, err := os.ReadFile("../../docs/fixtures/neox-token-register.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Response struct {
			Result []struct {
				Address     common.Address `json:"address"`
				Topics      []common.Hash  `json:"topics"`
				Data        hexutil.Bytes  `json:"data"`
				BlockNumber hexutil.Uint64 `json:"blockNumber"`
				TxHash      common.Hash    `json:"transactionHash"`
				BlockHash   common.Hash    `json:"blockHash"`
				LogIndex    hexutil.Uint   `json:"logIndex"`
			} `json:"result"`
		} `json:"response"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	var out []ethtypes.Log
	for _, l := range f.Response.Result {
		out = append(out, ethtypes.Log{Address: l.Address, Topics: l.Topics, Data: l.Data, BlockNumber: uint64(l.BlockNumber), TxHash: l.TxHash, BlockHash: l.BlockHash, Index: uint(l.LogIndex)})
	}
	if len(out) != 2 {
		t.Fatalf("fixture logs: %d", len(out))
	}
	return out
}

func TestDecodeNeoXTokenRegisterMainnet(t *testing.T) {
	logs := mainnetTokenRegisterLogs(t)
	at := time.Unix(1700000000, 0).UTC()
	for i, want := range [][2]string{
		{"ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5", "0xc28736dc83f4fd43d6fb832fd93c3ee7bb26828f"}, // NEO
		{"57d1761945697a2257be76b756dcc9c19b512ff1", "0xe816dee05cf6d0f2a57eb4c489241d8326b5d106"}, // NDMEME
	} {
		l := logs[i]
		if l.Topics[0] != sigTokenRegister {
			t.Fatalf("topic %s", l.Topics[0])
		}
		o, err := decodeNeoXTokenRegister(l, at)
		if err != nil {
			t.Fatal(err)
		}
		id, e := o.Identity, o.Evidence
		if o.Fact != datastore.FactTokenRegistration || id.BridgeType != types.BridgeTypeToken || id.Nonce != 0 ||
			!strings.EqualFold(strings.TrimPrefix(id.SourceToken, "0x"), want[0]) || !strings.EqualFold(id.DestinationToken, want[1]) ||
			e.Chain != "neo_x" || e.BlockHeight != l.BlockNumber || e.TxHash != l.TxHash.Hex() || !e.ObservedAt.Equal(at) {
			t.Fatalf("log %d: %+v", i, o)
		}
	}
	// Synthetic: layouts that are not the deployed event.
	for name, edit := range map[string]func(l *ethtypes.Log){
		"short data":     func(l *ethtypes.Log) { l.Data = l.Data[:5*32] },
		"N3 word dirty":  func(l *ethtypes.Log) { l.Data = append([]byte{1}, l.Data[1:]...) },
		"no token topic": func(l *ethtypes.Log) { l.Topics = l.Topics[:1] },
	} {
		l := logs[0]
		l.Data = append([]byte(nil), l.Data...)
		edit(&l)
		if _, err := decodeNeoXTokenRegister(l, at); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

// Synthetic N3 TokenRegister of the real NEO pair, shaped as the mainnet
// manifest declares: (Hash160 NeoN3Token, TokenConfig [neoXToken, fee,
// minAmount, maxAmount, maxWithdrawals, decimalScalingFactor]).
func n3TokenRegister(bridge util.Uint160, configFields int) state.NotificationEvent {
	n3, _ := util.Uint160DecodeStringLE("ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5")
	x := common.HexToAddress("0xc28736dc83f4fd43d6fb832fd93c3ee7bb26828f").Bytes()
	for i, j := 0, len(x)-1; i < j; i, j = i+1, j-1 {
		x[i], x[j] = x[j], x[i]
	}
	cfg := []stackitem.Item{stackitem.NewByteArray(x)}
	for len(cfg) < configFields {
		cfg = append(cfg, stackitem.NewBigInteger(big.NewInt(1)))
	}
	return state.NotificationEvent{ScriptHash: bridge, Name: "TokenRegister", Item: stackitem.NewArray([]stackitem.Item{stackitem.NewByteArray(n3.BytesBE()), stackitem.NewStruct(cfg)})}
}

func TestDecodeN3TokenRegister(t *testing.T) {
	proc, _ := newTestProcessor(t)
	idx := &N3Indexer{processor: proc, contracts: []util.Uint160{proc.neoXBridge, proc.messageBridge}}
	at := time.Unix(100, 0).UTC()
	_, obs, err := idx.decodeN3Executions([]state.Execution{{VMState: vmstate.Halt, Events: []state.NotificationEvent{n3TokenRegister(proc.neoXBridge, 6)}}}, 7_000_000, "block", "tx", at)
	if err != nil || len(obs) != 1 {
		t.Fatalf("%v %+v", err, obs)
	}
	o := obs[0]
	if o.Fact != datastore.FactTokenRegistration || o.Identity.SourceToken != "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5" ||
		o.Identity.DestinationToken != "c28736dc83f4fd43d6fb832fd93c3ee7bb26828f" || o.Evidence.Chain != "neo_n3" ||
		o.Evidence.BlockHeight != 7_000_000 || o.Evidence.TxHash != "tx" || o.Evidence.Position != "0:0" || !o.Evidence.ObservedAt.Equal(at) {
		t.Fatalf("registration: %+v", o)
	}
	// A FAULT execution or another contract's notification registers nothing.
	other := n3TokenRegister(util.Uint160{9}, 6)
	if _, obs, err := idx.decodeN3Executions([]state.Execution{{VMState: vmstate.Fault, Events: []state.NotificationEvent{n3TokenRegister(proc.neoXBridge, 6)}}, {VMState: vmstate.Halt, Events: []state.NotificationEvent{other}}}, 7_000_000, "block", "tx", at); err != nil || len(obs) != 0 {
		t.Fatalf("%v %+v", err, obs)
	}
	// Synthetic: a config that is not the deployed layout stops the block.
	if _, _, err := idx.decodeN3Executions([]state.Execution{{VMState: vmstate.Halt, Events: []state.NotificationEvent{n3TokenRegister(proc.neoXBridge, 5)}}}, 7_000_000, "block", "tx", at); err == nil {
		t.Fatal("malformed TokenRegister accepted")
	}
}

// Live Neo X indexing stores a registration in its range's checkpoint: the
// real NEO TokenRegister log, placed in block 100 of the RPC fixture.
func TestNeoXIndexingStoresRegistration(t *testing.T) {
	reg := mainnetTokenRegisterLogs(t)[0]
	f := newOptionalTraceFixture(t, "ok", &ethtypes.Log{Address: reg.Address, Topics: reg.Topics, Data: reg.Data})
	if err := f.idx.processBlockRange(context.Background(), 100, 103); err != nil {
		t.Fatal(err)
	}
	states, err := datastore.NewBridgeStateStore(f.store).ListBridgeStates()
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, st := range states {
		if st.BridgeType != types.BridgeTypeToken || st.SrcToken == nil || !strings.Contains(strings.ToLower(*st.SrcToken+*st.DstToken), "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5") {
			continue
		}
		side := st.SourceState // Neo X -> N3: the Neo X withdrawal state
		if st.SrcChain == "neo_n3" {
			side = st.DestState // N3 -> Neo X: the Neo X deposit state
		}
		if side == nil || !side.Initial || side.Nonce != 0 || side.BlockNumber != 100 {
			t.Fatalf("%s: %+v", st.InstanceID, side)
		}
		found++
	}
	if found != 2 {
		t.Fatalf("registered instances: %d", found)
	}
}

// Live N3 indexing stores a decoded registration with the block's
// checkpoint (synthetic notification, as above).
func TestN3IndexingStoresRegistration(t *testing.T) {
	opts := badger.DefaultOptions("").WithInMemory(true)
	opts.Logger = nil
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	store := datastore.NewStoreFromDB(db, slog.Default())
	opStore := datastore.NewOperationStore(store, datastore.NewBridgeStateStore(store))
	proc, err := NewN3EventProcessor(opStore, testNeoXBridgeHash, testMessageBridgeHash, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	idx := &N3Indexer{processor: proc, contracts: []util.Uint160{proc.neoXBridge, proc.messageBridge}, store: store, opStore: opStore,
		bridgeStateStore: datastore.NewBridgeStateStore(store)}
	_, obs, err := idx.decodeN3Executions([]state.Execution{{VMState: vmstate.Halt, Events: []state.NotificationEvent{n3TokenRegister(proc.neoXBridge, 6)}}}, 7_000_000, "block", "0xreg", time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.applyProcessedBlockWithLifecycle(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 7_000_000}, nil, obs); err != nil {
		t.Fatal(err)
	}
	states, err := datastore.NewBridgeStateStore(store).ListBridgeStates()
	if err != nil || len(states) != 2 {
		t.Fatalf("%v %+v", err, states)
	}
	for _, st := range states {
		side := st.DestState // Neo X -> N3: the N3 withdrawal state
		if st.SrcChain == "neo_n3" {
			side = st.SourceState // N3 -> Neo X: the N3 deposit state
		}
		if side == nil || !side.Initial || side.TxHash != "0xreg" || side.BlockNumber != 7_000_000 {
			t.Fatalf("%s: %+v", st.InstanceID, side)
		}
	}
}

func hasRegistration(obs []datastore.LifecycleObservation) bool {
	for _, o := range obs {
		if o.Fact == datastore.FactTokenRegistration {
			return true
		}
	}
	return false
}

// Both N3 recovery builders assemble their batch with n3Batch: the range's
// registrations go to Registrations, never to Observations.
func TestN3RecoveryBatchCarriesRegistrations(t *testing.T) {
	proc, _ := newTestProcessor(t)
	idx := &N3Indexer{processor: proc, contracts: []util.Uint160{proc.neoXBridge, proc.messageBridge}}
	_, reg, err := idx.decodeN3Executions([]state.Execution{{VMState: vmstate.Halt, Events: []state.NotificationEvent{n3TokenRegister(proc.neoXBridge, 6)}}}, 1203, "block", "0xreg", time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	other := datastore.LifecycleObservation{Fact: datastore.FactSettlement, Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeNative, Direction: types.DirectionWithdrawal, Nonce: 3}}
	r := &Recoverer{chain: chainN3, n3: idx}
	b, err := r.n3Batch([]n3BlockResult{{observations: []datastore.LifecycleObservation{other}}, {observations: reg}})
	if err != nil || len(b.Registrations) != 1 || b.Registrations[0].Evidence.TxHash != "0xreg" || len(b.Observations) != 1 || hasRegistration(b.Observations) {
		t.Fatalf("%v %+v", err, b)
	}
}

// The Neo X recovery replay carries the real NEO registration, placed in
// block 100 of the RPC fixture, in Registrations.
func TestNeoXRecoveryReplayCarriesRegistrations(t *testing.T) {
	reg := mainnetTokenRegisterLogs(t)[0]
	f := newOptionalTraceFixture(t, "ok", &ethtypes.Log{Address: reg.Address, Topics: reg.Topics, Data: reg.Data})
	client, err := neox.NewClient(context.Background(), []string{f.url}, slog.Default(), 0)
	if err != nil {
		t.Fatal(err)
	}
	rec := NewNeoXRecoverer(client, f.store, f.opStore, testTokenBridgeAddr, testMessageBridgeAddr, 1, slog.Default())
	_, b, err := rec.replay(context.Background(), 100, 103)
	if err != nil || len(b.Registrations) != 1 || b.Registrations[0].Evidence.BlockHeight != 100 || hasRegistration(b.Observations) {
		t.Fatalf("%v registrations %+v", err, b.Registrations)
	}
}
