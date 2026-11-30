package indexer

import (
	"fmt"
	"math/big"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// readFirstDynamicBytes returns the first ABI-encoded `bytes` argument in data.
// data is the non-indexed ABI tail for MessageSend(uint256,address,bytes,bytes,bytes32,bytes32).
func readFirstDynamicBytes(data []byte) ([]byte, error) { return readDynamicBytes(data, 0) }

// readDynamicBytes returns the ABI-encoded `bytes` whose head word is at
// index i of data (MessageSend: 0 metadata, 1 message).
func readDynamicBytes(data []byte, i int) ([]byte, error) {
	if len(data) < 32*(i+1)+32 {
		return nil, fmt.Errorf("MessageSend data too short")
	}
	offset := new(big.Int).SetBytes(data[32*i : 32*i+32])
	if !offset.IsUint64() || offset.Uint64() > uint64(len(data))-32 {
		return nil, fmt.Errorf("invalid MessageSend offset")
	}
	off := offset.Uint64()
	length := new(big.Int).SetBytes(data[off : off+32])
	start := off + 32
	if !length.IsUint64() || length.Uint64() > uint64(len(data))-start {
		return nil, fmt.Errorf("invalid MessageSend bytes length")
	}
	return data[start : start+length.Uint64()], nil
}

// readAMBMessageType reads AMBTypes.MessageType from the first word of ABI-encoded metadata.
func readAMBMessageType(encodedMetadata []byte) (uint8, error) {
	if len(encodedMetadata) < 32 {
		return 0, fmt.Errorf("metadata too short")
	}
	v := new(big.Int).SetBytes(encodedMetadata[0:32]).Uint64()
	if v > 2 {
		return 0, fmt.Errorf("invalid message type %d", v)
	}
	return uint8(v), nil
}

func ambMessageTypeString(t uint8) string {
	switch t {
	case 0:
		return types.AMBMessageTypeExecutable
	case 1:
		return types.AMBMessageTypeStoreOnly
	case 2:
		return types.AMBMessageTypeResult
	default:
		return ""
	}
}

func ambTypePtrFromMessageSendData(data []byte) *string {
	enc, err := readFirstDynamicBytes(data)
	if err != nil {
		return nil
	}
	t, err := readAMBMessageType(enc)
	if err != nil {
		return nil
	}
	s := ambMessageTypeString(t)
	if s == "" {
		return nil
	}
	return &s
}
