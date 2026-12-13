/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package blockcutter

import (
	"time"

	"github.com/hyperledger/fabric/common/channelconfig"
	"github.com/hyperledger/fabric/common/flogging"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	cb "github.com/hyperledger/fabric/protos/common"
	"github.com/hyperledger/fabric/protos/utils"
)

var logger = flogging.MustGetLogger("orderer.common.blockcutter")

type OrdererConfigFetcher interface {
	OrdererConfig() (channelconfig.Orderer, bool)
}

// Receiver defines a sink for the ordered broadcast messages
type Receiver interface {
	// Ordered should be invoked sequentially as messages are ordered
	// Each batch in `messageBatches` will be wrapped into a block.
	// `pending` indicates if there are still messages pending in the receiver.
	Ordered(msg *cb.Envelope) (messageBatches [][]*cb.Envelope, pending bool)

	// Cut returns the current batch and starts a new one
	Cut() []*cb.Envelope
}

type receiver struct {
	sharedConfigFetcher   OrdererConfigFetcher
	pendingBatch          []*cb.Envelope
	pendingBatchSizeBytes uint32

	PendingBatchStartTime time.Time
	ChannelID             string
	Metrics               *Metrics
	readersByKey          map[stateKey][]int
	writersByKey          map[stateKey][]int
}

// NewReceiverImpl creates a Receiver implementation based on the given configtxorderer manager
func NewReceiverImpl(channelID string, sharedConfigFetcher OrdererConfigFetcher, metrics *Metrics) Receiver {
	return &receiver{
		sharedConfigFetcher: sharedConfigFetcher,
		Metrics:             metrics,
		ChannelID:           channelID,
		readersByKey:        map[stateKey][]int{},
		writersByKey:        map[stateKey][]int{},
	}
}

// Ordered should be invoked sequentially as messages are ordered
//
// messageBatches length: 0, pending: false
//   - impossible, as we have just received a message
// messageBatches length: 0, pending: true
//   - no batch is cut and there are messages pending
// messageBatches length: 1, pending: false
//   - the message count reaches BatchSize.MaxMessageCount
// messageBatches length: 1, pending: true
//   - the current message will cause the pending batch size in bytes to exceed BatchSize.PreferredMaxBytes.
// messageBatches length: 2, pending: false
//   - the current message size in bytes exceeds BatchSize.PreferredMaxBytes, therefore isolated in its own batch.
// messageBatches length: 2, pending: true
//   - impossible
//
// Note that messageBatches can not be greater than 2.
func (r *receiver) Ordered(msg *cb.Envelope) (messageBatches [][]*cb.Envelope, pending bool) {
	if len(r.pendingBatch) == 0 {
		// We are beginning a new batch, mark the time
		r.PendingBatchStartTime = time.Now()
	}

	ordererConfig, ok := r.sharedConfigFetcher.OrdererConfig()
	if !ok {
		logger.Panicf("Could not retrieve orderer config to query batch parameters, block cutting is not possible")
	}

	batchSize := ordererConfig.BatchSize()

	messageSizeBytes := messageSizeBytes(msg)
	if messageSizeBytes > batchSize.PreferredMaxBytes {
		logger.Debugf("The current message, with %v bytes, is larger than the preferred batch size of %v bytes and will be isolated.", messageSizeBytes, batchSize.PreferredMaxBytes)

		// cut pending batch, if it has any messages
		if len(r.pendingBatch) > 0 {
			messageBatch := r.Cut()
			messageBatches = append(messageBatches, messageBatch)
		}

		// create new batch with single message
		messageBatches = append(messageBatches, []*cb.Envelope{msg})

		// Record that this batch took no time to fill
		r.Metrics.BlockFillDuration.With("channel", r.ChannelID).Observe(0)

		return
	}

	messageWillOverflowBatchSizeBytes := r.pendingBatchSizeBytes+messageSizeBytes > batchSize.PreferredMaxBytes

	if messageWillOverflowBatchSizeBytes {
		logger.Debugf("The current message, with %v bytes, will overflow the pending batch of %v bytes.", messageSizeBytes, r.pendingBatchSizeBytes)
		logger.Debugf("Pending batch would overflow if current message is added, cutting batch now.")
		messageBatch := r.Cut()
		r.PendingBatchStartTime = time.Now()
		messageBatches = append(messageBatches, messageBatch)
	}

	logger.Debugf("Enqueuing message into batch")

	reads, writes, err := decodeReadWriteSet(msg)
	if err != nil {
		logger.Debugf("Ordering message without conflict detection: %s", err)
	} else {
		if r.repeatsPendingUpdate(reads, writes) {
			logger.Debugf("Dropping transaction that updates a key already updated in this batch")
			return messageBatches, len(r.pendingBatch) > 0
		}
		position := len(r.pendingBatch)
		for key := range reads {
			r.readersByKey[key] = append(r.readersByKey[key], position)
		}
		for key := range writes {
			r.writersByKey[key] = append(r.writersByKey[key], position)
		}
	}

	r.pendingBatch = append(r.pendingBatch, msg)
	r.pendingBatchSizeBytes += messageSizeBytes
	pending = true

	if uint32(len(r.pendingBatch)) >= batchSize.MaxMessageCount {
		logger.Debugf("Batch size met, cutting batch")
		messageBatch := r.Cut()
		messageBatches = append(messageBatches, messageBatch)
		pending = false
	}

	return
}

// Cut returns the current batch and starts a new one
func (r *receiver) Cut() []*cb.Envelope {
	r.Metrics.BlockFillDuration.With("channel", r.ChannelID).Observe(time.Since(r.PendingBatchStartTime).Seconds())
	r.PendingBatchStartTime = time.Time{}
	batch := r.pendingBatch

	if len(batch) > 1 {
		batch = r.readersBeforeWriters(batch)
	}

	r.pendingBatch = nil
	r.pendingBatchSizeBytes = 0

	r.readersByKey = map[stateKey][]int{}
	r.writersByKey = map[stateKey][]int{}

	return batch
}

func messageSizeBytes(message *cb.Envelope) uint32 {
	return uint32(len(message.Payload) + len(message.Signature))
}

type stateKey struct {
	namespace string
	key       string
}

func decodeReadWriteSet(msg *cb.Envelope) (reads, writes map[stateKey]bool, err error) {
	action, err := utils.GetActionFromEnvelopeMsg(msg)
	if err != nil {
		return nil, nil, err
	}
	txRWSet := &rwsetutil.TxRwSet{}
	if err := txRWSet.FromProtoBytes(action.Results); err != nil {
		return nil, nil, err
	}
	reads = map[stateKey]bool{}
	writes = map[stateKey]bool{}
	for _, ns := range txRWSet.NsRwSets {
		for _, read := range ns.KvRwSet.Reads {
			reads[stateKey{ns.NameSpace, read.GetKey()}] = true
		}
		for _, write := range ns.KvRwSet.Writes {
			writes[stateKey{ns.NameSpace, write.GetKey()}] = true
		}
	}
	return reads, writes, nil
}

func (r *receiver) repeatsPendingUpdate(reads, writes map[stateKey]bool) bool {
	for key := range writes {
		if reads[key] && intersects(r.readersByKey[key], r.writersByKey[key]) {
			return true
		}
	}
	return false
}

func intersects(a, b []int) bool {
	for _, x := range a {
		for _, y := range b {
			if x == y {
				return true
			}
		}
	}
	return false
}

func (r *receiver) readersBeforeWriters(batch []*cb.Envelope) []*cb.Envelope {
	writersAfter := make([]map[int]bool, len(batch))
	readersBefore := make([]map[int]bool, len(batch))
	remaining := map[int]bool{}
	for i := range batch {
		writersAfter[i] = map[int]bool{}
		readersBefore[i] = map[int]bool{}
		remaining[i] = true
	}
	for key, writers := range r.writersByKey {
		for _, reader := range r.readersByKey[key] {
			for _, writer := range writers {
				if reader != writer {
					writersAfter[reader][writer] = true
					readersBefore[writer][reader] = true
				}
			}
		}
	}

	remove := func(i int) {
		delete(remaining, i)
		for writer := range writersAfter[i] {
			delete(readersBefore[writer], i)
		}
		for reader := range readersBefore[i] {
			delete(writersAfter[reader], i)
		}
	}

	ordered := make([]*cb.Envelope, 0, len(batch))
	for len(remaining) > 0 {
		progressed := false
		mostConflicted, mostConflicts := -1, -1
		for i := range batch {
			if !remaining[i] {
				continue
			}
			if len(readersBefore[i]) == 0 {
				ordered = append(ordered, batch[i])
				remove(i)
				progressed = true
				continue
			}
			if conflicts := len(readersBefore[i]) * len(writersAfter[i]); conflicts > mostConflicts {
				mostConflicted, mostConflicts = i, conflicts
			}
		}
		if !progressed {
			logger.Debugf("Dropping transaction at position %d to break a conflict cycle", mostConflicted)
			remove(mostConflicted)
		}
	}
	return ordered
}
