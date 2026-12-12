package pruner

import (
	"context"
	"sync"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
)

// rawRecordHandlerSet makes the handlers of one partition worker's delete-at-height query, run with
// QueryPartitionsRawContext, and sends each handler's last partial chunk once the query returns.
//
// The client creates one handler per node command, including retried commands, and runs the handlers
// of different nodes concurrently. Each handler decodes its records in the goroutine that read them
// off the wire, with no per-record channel, and passes every full chunk to submit there. submit blocks
// while the worker's chunk group is full, so a slow delete batch slows the wire read rather than
// letting records pile up. A handler checks ctx before each submit and, once it is done, returns its
// error, which aborts the query. The check is not atomic with the submit, so a chunk can still be
// handed over just after the cancellation, as the record stream's processor could.
type rawRecordHandlerSet struct {
	ctx       context.Context
	namespace string
	setName   string

	// binNames are the query's bin names. A decoded bin is keyed by the matching name here, so
	// a record does not allocate its bin names.
	binNames  []string
	chunkSize int
	submit    func([]*aerospike.Result)

	mu       sync.Mutex
	handlers []*rawRecordHandler
}

func newRawRecordHandlerSet(ctx context.Context, namespace, setName string, binNames []string, chunkSize int, submit func([]*aerospike.Result)) *rawRecordHandlerSet {
	return &rawRecordHandlerSet{
		ctx:       ctx,
		namespace: namespace,
		setName:   setName,
		binNames:  binNames,
		chunkSize: chunkSize,
		submit:    submit,
	}
}

// newHandler is the query's handler factory.
func (s *rawRecordHandlerSet) newHandler() aerospike.RawRecordHandler {
	h := &rawRecordHandler{set: s, chunk: make([]*aerospike.Result, 0, s.chunkSize)}

	s.mu.Lock()
	s.handlers = append(s.handlers, h)
	s.mu.Unlock()

	return h
}

// flushAll submits every handler's partial chunk. It is called once the query has returned, when no
// handler is running. Once ctx is done it stops and returns ctx's error, and the chunks it has not
// submitted are dropped.
func (s *rawRecordHandlerSet) flushAll() error {
	s.mu.Lock()
	handlers := append([]*rawRecordHandler(nil), s.handlers...)
	s.mu.Unlock()

	for _, h := range handlers {
		if err := h.flush(); err != nil {
			return err
		}
	}

	return nil
}

// finish submits every handler's partial chunk, then waits for every chunk started, with wait, so no
// delete batch outlives the worker. It returns a chunk's error first, else the error of a flush that
// ctx stopped, which left records unsubmitted.
func (s *rawRecordHandlerSet) finish(wait func() error) error {
	flushErr := s.flushAll()

	if err := wait(); err != nil {
		return err
	}

	return flushErr
}

// binName is the query's own string for a bin name, so the map key costs no allocation.
func (s *rawRecordHandlerSet) binName(name []byte) string {
	for _, n := range s.binNames {
		if n == string(name) {
			return n
		}
	}

	return string(name)
}

// rawRecordHandler turns the records one node command delivers into the aerospike.Result chunks
// processRecordChunk takes, with the key, bins and types the BinMap query gave.
type rawRecordHandler struct {
	set   *rawRecordHandlerSet
	cur   *aerospike.Record
	chunk []*aerospike.Result
}

// BeginRecord starts a record. A record begun before a failed or aborted command, and never ended,
// is replaced here and never submitted.
func (h *rawRecordHandler) BeginRecord(digest []byte, generation, expiration uint32) error {
	// NewKeyWithDigest copies the digest, which is only valid during this call.
	key, err := aerospike.NewKeyWithDigest(h.set.namespace, h.set.setName, nil, digest)
	if err != nil {
		return err
	}

	h.cur = &aerospike.Record{Key: key, Generation: generation, Expiration: expiration}

	return nil
}

// Bin decodes one bin with the client's own decoder, which copies what it keeps out of value. As in
// the BinMap query, a repeated name keeps its last value and a record with no bins has nil Bins.
func (h *rawRecordHandler) Bin(name []byte, particleType int, value []byte) error {
	decoded, err := aerospike.DecodeParticle(particleType, value)
	if err != nil {
		return err
	}

	if h.cur.Bins == nil {
		h.cur.Bins = make(aerospike.BinMap, len(h.set.binNames))
	}

	h.cur.Bins[h.set.binName(name)] = decoded

	return nil
}

// EndRecord adds the record to the chunk and submits the chunk once it holds chunkSize records. If
// ctx is done when the chunk is full, it returns ctx's error instead, which aborts the query.
func (h *rawRecordHandler) EndRecord() error {
	h.chunk = append(h.chunk, &aerospike.Result{Record: h.cur})
	h.cur = nil

	if len(h.chunk) >= h.set.chunkSize {
		return h.flush()
	}

	return nil
}

// DiscardRecord drops a record the query's MaxRecords limit turned away.
func (h *rawRecordHandler) DiscardRecord() {
	h.cur = nil
}

// flush submits the chunk, unless ctx is done.
func (h *rawRecordHandler) flush() error {
	if len(h.chunk) == 0 {
		return nil
	}

	if err := h.set.ctx.Err(); err != nil {
		return err
	}

	chunk := h.chunk
	h.chunk = make([]*aerospike.Result, 0, h.set.chunkSize)

	h.set.submit(chunk)

	return nil
}
