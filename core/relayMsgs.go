package core

import (
	"context"
	"fmt"
	"sync"

	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/gogoproto/proto"
	"github.com/hyperledger-labs/yui-relayer/log"
)

// RelayMsgs contains the msgs that need to be sent to both a src and dst chain
// after a given relay round. MaxTxSize and MaxMsgLength are ignored if they are
// set to zero.
type RelayMsgs struct {
	Src          []sdk.Msg `json:"src"`
	Dst          []sdk.Msg `json:"dst"`
	MaxTxSize    uint64    `json:"max_tx_size"`    // maximum permitted size of the msgs in a bundled relay transaction
	MaxMsgLength uint64    `json:"max_msg_length"` // maximum amount of messages in a bundled relay transaction

	Last      bool `json:"last"`
	Succeeded bool `json:"success"`

	SrcMsgIDs []MsgID `json:"src_msg_ids"`
	DstMsgIDs []MsgID `json:"dst_msg_ids"`
}

// NewRelayMsgs returns an initialized version of relay messages
func NewRelayMsgs() *RelayMsgs {
	return &RelayMsgs{Src: []sdk.Msg{}, Dst: []sdk.Msg{}, Last: false, Succeeded: false}
}

// Ready returns true if there are messages to relay
func (r *RelayMsgs) Ready() bool {
	return r != nil && (len(r.Src) > 0 || len(r.Dst) > 0)
}

// Success returns the success var
func (r *RelayMsgs) Success() bool {
	return r.Succeeded
}

func (r *RelayMsgs) IsMaxTx(msgLen, txSize uint64) bool {
	return (r.MaxMsgLength != 0 && msgLen > r.MaxMsgLength) ||
		(r.MaxTxSize != 0 && txSize > r.MaxTxSize)
}

// Send sends the messages with appropriate output. The src and dst batches go
// to different chains and are built from state already committed on the
// counterparty, so the two sides are sent concurrently: a side no longer waits
// for the other side's commit.
func (r *RelayMsgs) Send(ctx context.Context, src, dst Chain) {
	logger := GetChannelPairLogger(src, dst)

	var (
		wg                   sync.WaitGroup
		srcMsgIDs, dstMsgIDs []MsgID
		srcOK, dstOK         bool
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		srcMsgIDs, srcOK = r.sendSide(ctx, logger, src, r.Src, "src")
	}()
	go func() {
		defer wg.Done()
		dstMsgIDs, dstOK = r.sendSide(ctx, logger, dst, r.Dst, "dst")
	}()
	wg.Wait()

	r.Succeeded = srcOK && dstOK
	r.SrcMsgIDs = srcMsgIDs
	r.DstMsgIDs = dstMsgIDs
}

// sendSide submits msgs to chain in batches bounded by MaxMsgLength and
// MaxTxSize. It returns the msg IDs (nil entries for failed batches) and
// whether every batch succeeded.
func (r *RelayMsgs) sendSide(ctx context.Context, logger *log.RelayLogger, chain Chain, all []sdk.Msg, side string) ([]MsgID, bool) {
	//nolint:prealloc // can not be pre allocated
	var (
		msgLen, txSize uint64
		msgs           []sdk.Msg
	)
	ok := true
	msgIDs := make([]MsgID, len(all))
	sent := 0

	submit := func() {
		logger := &log.RelayLogger{Logger: logger.With(
			"msgs", msgsToLoggable(msgs),
			"side", side,
		)}
		ids, err := chain.SendMsgs(ctx, msgs)
		if err != nil {
			logger.ErrorContext(ctx, "failed to send msgs", err)
		} else {
			logger.InfoContext(ctx, "successfully sent msgs")
		}
		ok = ok && (err == nil)
		if err == nil {
			copy(msgIDs[sent:], ids)
		}
		sent += len(msgs)
	}

	for _, msg := range all {
		bz, err := proto.Marshal(msg)
		if err != nil {
			logger.ErrorContext(ctx, "failed to marshal msg", err)
			panic(err)
		}

		msgLen++
		txSize += uint64(len(bz))

		if r.IsMaxTx(msgLen, txSize) {
			submit()
			// clear the current batch and reset variables
			msgLen, txSize = 1, uint64(len(bz))
			msgs = []sdk.Msg{}
		}
		msgs = append(msgs, msg)
	}

	// submit leftover msgs
	if len(msgs) > 0 {
		submit()
	}
	return msgIDs, ok
}

func msgsToLoggable(msgs []sdk.Msg) []string {
	var ret []string
	for _, msg := range msgs {
		ret = append(ret, fmt.Sprintf("%#v", msg))
	}
	return ret
}

// Merge merges the argument into the receiver
func (r *RelayMsgs) Merge(other *RelayMsgs) {
	r.Src = append(r.Src, other.Src...)
	r.Dst = append(r.Dst, other.Dst...)
}
