package core_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	sdk "github.com/cosmos/cosmos-sdk/types"
	clienttypes "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"

	"github.com/hyperledger-labs/yui-relayer/chains/tendermint"
	"github.com/hyperledger-labs/yui-relayer/core"
	"github.com/hyperledger-labs/yui-relayer/log"
)

// sendChain is a core.Chain whose SendMsgs is a callback; the other methods
// are not used by RelayMsgs.Send.
type sendChain struct {
	core.Chain
	id   string
	send func(ctx context.Context, msgs []sdk.Msg) ([]core.MsgID, error)
}

func (c *sendChain) ChainID() string     { return c.id }
func (c *sendChain) Path() *core.PathEnd { return &core.PathEnd{ChainID: c.id} }
func (c *sendChain) SendMsgs(ctx context.Context, msgs []sdk.Msg) ([]core.MsgID, error) {
	return c.send(ctx, msgs)
}

func testMsgs(n int) []sdk.Msg {
	msgs := make([]sdk.Msg, n)
	for i := range msgs {
		msgs[i] = &clienttypes.MsgUpdateClient{ClientId: fmt.Sprintf("client-%d", i)}
	}
	return msgs
}

// batchIDs returns one ID per msg, tagged with the batch number and the
// position inside the batch.
func batchIDs(batch int, msgs []sdk.Msg) []core.MsgID {
	ids := make([]core.MsgID, len(msgs))
	for i := range msgs {
		ids[i] = &tendermint.MsgID{TxHash: fmt.Sprintf("b%d", batch), MsgIndex: uint32(i)}
	}
	return ids
}

func initTestLogger(t *testing.T) {
	t.Helper()
	if err := log.InitLoggerWithWriter("error", "text", io.Discard, false); err != nil {
		t.Fatal(err)
	}
}

// Each side blocks until the other side has started: a sequential Send would
// never get there.
func TestRelayMsgsSendSidesConcurrently(t *testing.T) {
	initTestLogger(t)
	var srcStarted, dstStarted sync.WaitGroup
	srcStarted.Add(1)
	dstStarted.Add(1)
	waitFor := func(wg *sync.WaitGroup) error {
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
			return nil
		case <-time.After(2 * time.Second):
			return errors.New("the other side was not sent concurrently")
		}
	}
	src := &sendChain{id: "src", send: func(_ context.Context, msgs []sdk.Msg) ([]core.MsgID, error) {
		srcStarted.Done()
		if err := waitFor(&dstStarted); err != nil {
			return nil, err
		}
		return batchIDs(0, msgs), nil
	}}
	dst := &sendChain{id: "dst", send: func(_ context.Context, msgs []sdk.Msg) ([]core.MsgID, error) {
		dstStarted.Done()
		if err := waitFor(&srcStarted); err != nil {
			return nil, err
		}
		return batchIDs(0, msgs), nil
	}}

	r := core.NewRelayMsgs()
	r.Src, r.Dst = testMsgs(2), testMsgs(3)
	r.Send(context.Background(), src, dst)

	if !r.Success() {
		t.Fatal("expected success")
	}
	if len(r.SrcMsgIDs) != 2 || len(r.DstMsgIDs) != 3 {
		t.Fatalf("unexpected msg ids: src %d dst %d", len(r.SrcMsgIDs), len(r.DstMsgIDs))
	}
}

// Batches keep the msg order and the IDs land at the msg positions; a failed
// batch leaves nil IDs, fails the whole Send and does not stop later batches.
func TestRelayMsgsSendBatches(t *testing.T) {
	initTestLogger(t)
	var srcBatches []int
	srcBatch := 0
	src := &sendChain{id: "src", send: func(_ context.Context, msgs []sdk.Msg) ([]core.MsgID, error) {
		srcBatches = append(srcBatches, len(msgs))
		srcBatch++
		return batchIDs(srcBatch, msgs), nil
	}}
	dstBatch := 0
	dst := &sendChain{id: "dst", send: func(_ context.Context, msgs []sdk.Msg) ([]core.MsgID, error) {
		dstBatch++
		if dstBatch == 1 {
			return nil, errors.New("batch failed")
		}
		return batchIDs(dstBatch, msgs), nil
	}}

	r := core.NewRelayMsgs()
	r.MaxMsgLength = 2
	r.Src, r.Dst = testMsgs(5), testMsgs(3)
	r.Send(context.Background(), src, dst)

	if r.Success() {
		t.Fatal("expected failure from the dst batch")
	}
	if fmt.Sprint(srcBatches) != "[2 2 1]" {
		t.Fatalf("unexpected src batches %v", srcBatches)
	}
	wantSrc := []string{"b1/0", "b1/1", "b2/0", "b2/1", "b3/0"}
	for i, id := range r.SrcMsgIDs {
		got := fmt.Sprintf("%s/%d", id.(*tendermint.MsgID).TxHash, id.(*tendermint.MsgID).MsgIndex)
		if got != wantSrc[i] {
			t.Fatalf("src id %d: got %s want %s", i, got, wantSrc[i])
		}
	}
	if r.DstMsgIDs[0] != nil || r.DstMsgIDs[1] != nil {
		t.Fatal("failed dst batch should leave nil ids")
	}
	if id, ok := r.DstMsgIDs[2].(*tendermint.MsgID); !ok || id.TxHash != "b2" {
		t.Fatalf("dst id after the failed batch: %v", r.DstMsgIDs[2])
	}
}
