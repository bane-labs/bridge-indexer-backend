package indexer

import (
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// CheckpointCompletions is the live Neo X event processor's storer: it
// records the processor's legacy completion calls (N3 deposits completed by
// Neo X events) instead of writing them, so the Neo X checkpoint applies them
// in its transaction, as recovery applies its recorded completions. The
// message deposit mirror, already transactional, is passed through.
type CheckpointCompletions struct {
	mirror  messageDepositMirrorUpdater
	pending []datastore.DestinationCompletion
}

// NewCheckpointCompletions records completions; mirror updates go to mirror.
func NewCheckpointCompletions(mirror messageDepositMirrorUpdater) *CheckpointCompletions {
	return &CheckpointCompletions{mirror: mirror}
}

func (c *CheckpointCompletions) UpdateOperationCompletion(bt types.BridgeType, dir types.Direction, nonce uint64, destBlock uint64, destTx string, at time.Time) error {
	c.pending = append(c.pending, datastore.DestinationCompletion{BridgeType: bt, Direction: dir, Nonce: nonce, DestBlock: destBlock, DestTxHash: destTx, CompletedAt: at})
	return nil
}

func (c *CheckpointCompletions) UpdateTokenOperationCompletionByDestToken(dir types.Direction, nonce uint64, destToken string, destBlock uint64, destTx string, at time.Time) error {
	c.pending = append(c.pending, datastore.DestinationCompletion{BridgeType: types.BridgeTypeToken, Direction: dir, Nonce: nonce, DestToken: destToken,
		DestBlock: destBlock, DestTxHash: destTx, CompletedAt: at})
	return nil
}

func (c *CheckpointCompletions) UpdateMessageDepositMirror(nonce uint64, root string, observedBlock uint64, observedTxHash string, observedTime time.Time) error {
	if c.mirror == nil {
		return nil
	}
	return c.mirror.UpdateMessageDepositMirror(nonce, root, observedBlock, observedTxHash, observedTime)
}

// take returns the recorded completions and forgets them.
func (c *CheckpointCompletions) take() []datastore.DestinationCompletion {
	out := c.pending
	c.pending = nil
	return out
}
