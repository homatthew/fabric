/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package blockcutter

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/hyperledger/fabric/common/metrics/disabled"
	cb "github.com/hyperledger/fabric/protos/common"
	"github.com/stretchr/testify/assert"
)

func workload(n int, s float64) []tx {
	r := rand.New(rand.NewSource(1))
	z := rand.NewZipf(r, s, 1, 9999)
	out := make([]tx, n)
	for i := range out {
		a, b := z.Uint64(), z.Uint64()
		for a == b {
			b = z.Uint64()
		}
		ca, sa, cB := fmt.Sprint("c", a), fmt.Sprint("s", a), fmt.Sprint("c", b)
		x := tx{name: fmt.Sprint(i)}
		switch r.Intn(6) {
		case 0:
			x.r, x.w = []string{sa}, []string{sa}
		case 1:
			x.r, x.w = []string{ca}, []string{ca}
		case 2:
			x.r, x.w = []string{ca, cB}, []string{ca, cB}
		case 3:
			x.r, x.w = []string{sa, ca}, []string{ca}
		case 4:
			x.r, x.w = []string{sa, ca, cB}, []string{sa, ca, cB}
		case 5:
			x.r = []string{sa, ca}
		}
		out[i] = x
	}
	return out
}

func TestSmallBankStreamShipsOnlyValidTransactions(t *testing.T) {
	for _, s := range []float64{1.01, 1.2, 1.5} {
		txs := workload(20000, s)
		envs := make([]*cb.Envelope, len(txs))
		by := map[string]tx{}
		for i, x := range txs {
			envs[i] = env(t, x)
			by[x.name] = x
		}
		r := NewReceiverImpl("ch", fetch{100}, NewMetrics(&disabled.Provider{}))
		var blocks [][]*cb.Envelope
		for _, e := range envs {
			b, _ := r.Ordered(e)
			blocks = append(blocks, b...)
		}
		if b := r.Cut(); len(b) > 0 {
			blocks = append(blocks, b)
		}
		shipped, valid := committed(blocks, by)
		assert.Equal(t, shipped, valid)
		t.Logf("zipf=%.2f blocks=%d shipped=%d valid=%d valid/block=%.1f", s, len(blocks), shipped, valid, float64(valid)/float64(len(blocks)))
	}
}
