/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package blockcutter

import (
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/hyperledger/fabric/common/channelconfig"
	"github.com/hyperledger/fabric/common/metrics/disabled"
	mockconfig "github.com/hyperledger/fabric/common/mocks/config"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/version"
	cb "github.com/hyperledger/fabric/protos/common"
	ab "github.com/hyperledger/fabric/protos/orderer"
	pb "github.com/hyperledger/fabric/protos/peer"
	"github.com/stretchr/testify/assert"
)

type fetch struct{ n uint32 }

func (f fetch) OrdererConfig() (channelconfig.Orderer, bool) {
	return &mockconfig.Orderer{BatchSizeVal: &ab.BatchSize{MaxMessageCount: f.n, PreferredMaxBytes: 1 << 20}}, true
}

func m(t *testing.T, p proto.Message) []byte {
	b, err := proto.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type tx struct {
	name string
	r, w []string
}

func env(t *testing.T, x tx) *cb.Envelope {
	return envFor(t, "cc", x)
}

func envFor(t *testing.T, chaincode string, x tx) *cb.Envelope {
	b := rwsetutil.NewRWSetBuilder()
	for _, k := range x.r {
		b.AddToReadSet(chaincode, k, version.NewHeight(1, 0))
	}
	for _, k := range x.w {
		b.AddToWriteSet(chaincode, k, []byte(x.name))
	}
	sim, err := b.GetTxSimulationResults()
	if err != nil {
		t.Fatal(err)
	}
	rw, _ := sim.GetPubSimulationBytes()
	act := m(t, &pb.ChaincodeAction{Results: rw})
	prp := m(t, &pb.ProposalResponsePayload{Extension: act})
	actionPayload := m(t, &pb.ChaincodeActionPayload{Action: &pb.ChaincodeEndorsedAction{ProposalResponsePayload: prp}})
	txb := m(t, &pb.Transaction{Actions: []*pb.TransactionAction{{Payload: actionPayload}}})
	ch := m(t, &cb.ChannelHeader{Type: int32(cb.HeaderType_ENDORSER_TRANSACTION), TxId: x.name})
	pl := m(t, &cb.Payload{Header: &cb.Header{ChannelHeader: ch}, Data: txb})
	return &cb.Envelope{Payload: pl, Signature: []byte(x.name)}
}

func committed(blocks [][]*cb.Envelope, byName map[string]tx) (shipped, valid int) {
	for _, block := range blocks {
		written := map[string]bool{}
		for _, e := range block {
			shipped++
			x := byName[string(e.Signature)]
			stale := false
			for _, key := range x.r {
				stale = stale || written[key]
			}
			if stale {
				continue
			}
			valid++
			for _, key := range x.w {
				written[key] = true
			}
		}
	}
	return shipped, valid
}

func names(block []*cb.Envelope) []string {
	out := []string{}
	for _, e := range block {
		out = append(out, string(e.Signature))
	}
	return out
}

func TestConflictOrdering(t *testing.T) {
	for _, c := range []struct {
		name string
		txs  []tx
		want []string
	}{
		{"reader moves before writer", []tx{{"W", nil, []string{"k"}}, {"R", []string{"k"}, []string{"z"}}}, []string{"R", "W"}},
		{"second update of a key is dropped", []tx{{"U1", []string{"k"}, []string{"k"}}, {"U2", []string{"k"}, []string{"k"}}}, []string{"U1"}},
		{"blind writes both survive in order", []tx{{"B1", nil, []string{"k"}}, {"B2", nil, []string{"k"}}}, []string{"B1", "B2"}},
		{"independent transactions keep order", []tx{{"A", nil, []string{"a"}}, {"B", nil, []string{"b"}}, {"C", nil, []string{"c"}}}, []string{"A", "B", "C"}},
		{"cycle loses one transaction", []tx{{"X", []string{"a"}, []string{"b"}}, {"Y", []string{"b"}, []string{"a"}}}, []string{"Y"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := NewReceiverImpl("ch", fetch{uint32(len(c.txs) + 1)}, NewMetrics(&disabled.Provider{}))
			for block := 0; block < 2; block++ {
				for _, x := range c.txs {
					_, pending := r.Ordered(env(t, x))
					assert.True(t, pending)
				}
				assert.Equal(t, c.want, names(r.Cut()))
			}
		})
	}
}

func TestSameKeyInDifferentChaincodesDoesNotConflict(t *testing.T) {
	r := NewReceiverImpl("ch", fetch{10}, NewMetrics(&disabled.Provider{}))
	update := tx{"U", []string{"k"}, []string{"k"}}
	r.Ordered(envFor(t, "cc1", update))
	r.Ordered(envFor(t, "cc2", update))
	assert.Len(t, r.Cut(), 2)
}
