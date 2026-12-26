// Random model test for UTXO stores. Each run draws a sequence of store operations, applies each
// one to the store and to a small in-memory model, and compares every live record after every
// operation. The model holds only rules that a comment or a conformance test states; each rule
// carries its citation. Where a store is known to differ, KnownDifferences names it and the model
// expects the store's answer, so a fixed store fails the run.
//
// Not covered: conflict resolution (ProcessConflicting), un-marking conflicting, lane positions,
// multi-transaction SpendAndCreate, coinbase maturity, reassigned outputs, defensive pruning,
// mining a conflicting transaction, and marking conflicting a family with a descendant that has no
// record (no contract says what that does).

package tests

import (
	"context"
	"flag"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

// ModelBudgetEnv names the variable that turns the fixed-seed run into a timed run with random
// seeds. Its value is a duration, and it is the time one backend gets.
const ModelBudgetEnv = "UTXO_MODEL_BUDGET"

// ModelBackend is what a store supplies to RandomOperations and RandomRaces.
type ModelBackend struct {
	// Open opens the store on the backend's data. A second Open with no Reset between reopens
	// the same data.
	Open func(ctx context.Context, s *settings.Settings) (utxostore.Store, error)
	// Package is the go test path of the package running the tests, for the rerun command.
	Package string
	// Reset empties the data for the next run. The last run's store is closed by then, unless one of
	// its calls or its close hung.
	Reset func() error
	// Pruner returns the pruner of a store just opened.
	Pruner func(s utxostore.Store) (pruner.Service, error)
	// Settings is the base settings; each run works on a copy.
	Settings *settings.Settings
	// SpendModel says how the store applies the spends of one transaction's inputs.
	SpendModel SpendModel
	// Differences names where the store is known to differ from the contract.
	Differences KnownDifferences
}

// KnownDifferences names the answers a store is known to give against the contract. The zero value
// is the contract.
type KnownDifferences struct {
	// LockedHidesSpent: the store tests a parent's lock before it looks at who spent the output, so
	// an input that is locked and spent by another answers ErrTxLocked, which callers read as "try
	// again later" (AtomicSpends comment, tests.go). See stores/utxo/sql/sql.go
	// trySendSpendBatchPerRow and trySendSpendBatchBulk.
	LockedHidesSpent bool
	// ConflictingNeedsParentRecord: SetConflicting notes the child on each parent's row, and fails
	// its whole batch on a parent with no record (stores/utxo/sql/sql.go
	// updateParentConflictingChildren). The contract of utxo.MarkConflictingRecursively is that the
	// transaction and every spending descendant become conflicting.
	ConflictingNeedsParentRecord bool
	// InputErrorsChained: when a spend call refuses several inputs, errors.Is on one input's Err
	// also matches the classes of the inputs refused after it. stores/utxo/sql/sql.go Spend builds
	// the call's error with errors.Join, which links the inputs' own error values one to the next.
	// Shortest case: create T1 with 2 outputs, freeze T1:0, spend T1:0 and an outpoint with no
	// record: the Err of the first input then matches ErrTxNotFound. The contract is that an input's
	// Err describes that input (utxo.Store SpendAndCreate, "per-input Err values for caller
	// inspection").
	InputErrorsChained bool
	// BornMinedIgnoresBlockHeight: a data-only record born mined gets its delete height from the call,
	// not floored at its block (stores/utxo/sql/sql.go unspendableMinedTxDAH; see flooredDAHSQL).
	// Case: create it in a block 3 above the call's height, then prune at the call's height + retention.
	BornMinedIgnoresBlockHeight bool
}

const (
	modelStartHeight = uint32(800_000)
	modelMaxLive     = 12
	modelMaxInOut    = 3
	modelSteps       = 60
	modelCallTimeout = 30 * time.Second
)

var modelLockingScript, _ = bscript.NewP2PKHFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa")

var (
	modelUnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
	// OP_FALSE OP_RETURN: never in the UTXO set (utxo.ShouldStoreOutputAsUTXO).
	modelDataScript = bscript.NewFromBytes([]byte{bscript.OpFALSE, bscript.OpRETURN, 0x01, 0x41})
)

type modelOutput struct {
	spender *chainhash.Hash
	input   int    // which of the spender's inputs spends it
	spentAt uint32 // height the spend was made at; a repeat keeps it, as the store does
	frozen  bool
	isData  bool
}

type modelTx struct {
	name          string
	tx            *bt.Tx
	outputs       []*modelOutput
	blocks        map[uint32]uint32 // block id to block height
	unmined       bool
	locked        bool
	conflicting   bool
	preserveUntil uint32 // 0 when not preserved
	bornCall      uint32 // the creating call's height when BornMinedIgnoresBlockHeight applies, else 0
	touched       bool   // an operation other than advance, prune or reopen has named it since create
}

func (x *modelTx) hash() chainhash.Hash { return *x.tx.TxIDChainHash() }

// fullySpent ignores data outputs, which are never in the UTXO set (utxo.ShouldStoreOutputAsUTXO).
func (x *modelTx) fullySpent() bool {
	for _, o := range x.outputs {
		if !o.isData && o.spender == nil {
			return false
		}
	}

	return true
}

func (x *modelTx) highestBlock() (height uint32) {
	for _, h := range x.blocks {
		height = max(height, h)
	}

	return height
}

// dueForDeletion is the set of records PreserveTransactions has something to protect from.
func (x *modelTx) dueForDeletion() bool {
	return x.conflicting || (x.fullySpent() && len(x.blocks) > 0 && !x.unmined)
}

// modelInput is one input of a transaction being submitted: an output of a model transaction, or,
// with p nil, an outpoint the store does not hold.
type modelInput struct {
	p    *modelTx
	vout int
}

// modelRun is the record of one run, kept apart from rapid's own replay: the store batches by
// time, so a replay need not fail the same way.
type modelRun struct {
	ops     []string
	failure string
}

// modelRecorder is the require.TestingT of a run. It keeps the text of the failed assertion.
type modelRecorder struct {
	t   *rapid.T
	run *modelRun
}

func (r *modelRecorder) Errorf(format string, args ...any) {
	if r.run.failure == "" {
		r.run.failure = fmt.Sprintf(format, args...)
	}

	r.t.Errorf(format, args...)
}

func (r *modelRecorder) FailNow() { r.t.FailNow() }

type modelMachine struct {
	t        *rapid.T
	r        *modelRecorder
	ctx      context.Context
	b        ModelBackend
	set      *settings.Settings
	store    utxostore.Store
	pruner   pruner.Service
	stats    *modelStats
	run      *modelRun
	calls    sync.WaitGroup // the store calls still running
	live     map[chainhash.Hash]*modelTx
	order    []chainhash.Hash // live records in creation order
	pruned   []*modelTx
	names    map[chainhash.Hash]string
	height   uint32
	blockID  uint32
	sequence uint32 // makes every transaction and outpoint of a run distinct
}

// op records one operation before it is executed, so the failing one is in the list.
func (m *modelMachine) op(kind, format string, args ...any) {
	m.stats.ops++
	m.stats.kinds[kind]++
	m.run.ops = append(m.run.ops, fmt.Sprintf("%s: %s (tip %d)", kind, fmt.Sprintf(format, args...), m.height))
}

type modelPanic struct{ value any }

func (p *modelPanic) Error() string { return fmt.Sprintf("%v", p.value) }

// start runs one store call on its own goroutine.
func (m *modelMachine) start(call func() error) <-chan error {
	done := make(chan error, 1)

	m.calls.Add(1)

	go func() {
		defer m.calls.Done()

		var err error

		defer func() {
			if p := recover(); p != nil {
				err = &modelPanic{p}
			}

			done <- err
		}()

		err = call()
	}()

	return done
}

// await returns the answer of a started call. A call that hangs or panics fails the run by
// assertion.
func (m *modelMachine) await(what string, done <-chan error) error {
	timer := time.NewTimer(modelCallTimeout)
	defer timer.Stop()

	select {
	case err := <-done:
		var p *modelPanic
		if errors.As(err, &p) {
			require.Failf(m.r, "store call panicked", "%s panicked: %v", what, p.value)
		}

		return err
	case <-timer.C:
		require.Failf(m.r, "store call hung", "%s did not return in %s", what, modelCallTimeout)

		return nil
	}
}

func (m *modelMachine) call(what string, f func() error) error { return m.await(what, m.start(f)) }

func (m *modelMachine) must(what string, f func() error) {
	require.NoError(m.r, m.call(what, f), "%s failed", what)
}

func (m *modelMachine) name(h *chainhash.Hash) string {
	if h == nil {
		return "unspent"
	}

	if n, ok := m.names[*h]; ok {
		return n
	}

	return h.String()
}

func (m *modelMachine) list() []*modelTx {
	out := make([]*modelTx, 0, len(m.order))
	for _, h := range m.order {
		out = append(out, m.live[h])
	}

	return out
}

func (m *modelMachine) transactions(ok func(*modelTx) bool) (out []*modelTx) {
	for _, x := range m.list() {
		if ok(x) {
			out = append(out, x)
		}
	}

	return out
}

// outputs lists the live non-data outputs that pass ok.
func (m *modelMachine) outputs(ok func(*modelTx, *modelOutput) bool) (out []modelInput) {
	for _, x := range m.list() {
		for vout, o := range x.outputs {
			if !o.isData && ok(x, o) {
				out = append(out, modelInput{x, vout})
			}
		}
	}

	return out
}

func (m *modelMachine) spendable() []modelInput {
	return m.outputs(func(p *modelTx, o *modelOutput) bool {
		return o.spender == nil && !o.frozen && !p.locked && !p.conflicting
	})
}

// pick draws one of candidates, or drops the operation when there is none.
func pick[V any](m *modelMachine, label string, candidates []V) V {
	if len(candidates) == 0 {
		m.t.Skip("nothing to do it to")
	}

	return candidates[rapid.IntRange(0, len(candidates)-1).Draw(m.t, label)]
}

// draw takes up to n distinct inputs from pool.
func (m *modelMachine) draw(pool []modelInput, n int, label string) (out []modelInput) {
	for i := 0; i < n && len(pool) > 0; i++ {
		j := rapid.IntRange(0, len(pool)-1).Draw(m.t, label)
		out = append(out, pool[j])
		pool = slices.Delete(slices.Clone(pool), j, j+1)
	}

	return out
}

func (m *modelMachine) describe(inputs []modelInput) string {
	parts := make([]string, len(inputs))
	for i, in := range inputs {
		if in.p == nil {
			parts[i] = "unknown"
		} else {
			parts[i] = fmt.Sprintf("%s:%d", in.p.name, in.vout)
		}
	}

	return strings.Join(parts, " ")
}

// build makes a transaction over the given inputs with 1 to 3 outputs. A nil parent is an
// outpoint that is in no record.
func (m *modelMachine) build(inputs []modelInput) *modelTx {
	tx := bt.NewTx()
	total := uint64(0)

	for _, in := range inputs {
		m.sequence++

		source := &bt.UTXO{Vout: 0, LockingScript: modelLockingScript, Satoshis: 1 << 50}

		if in.p == nil {
			h := chainhash.HashH([]byte(fmt.Sprintf("outside %d", m.sequence)))
			source.TxIDHash = &h
		} else {
			source.TxIDHash = in.p.tx.TxIDChainHash()
			source.Vout = uint32(in.vout)
			source.LockingScript = in.p.tx.Outputs[in.vout].LockingScript
			source.Satoshis = in.p.tx.Outputs[in.vout].Satoshis
		}

		total += source.Satoshis
		require.NoError(m.r, tx.FromUTXOs(source))
	}

	for _, in := range tx.Inputs {
		in.UnlockingScript = modelUnlockingScript
	}

	m.sequence++
	tx.LockTime = m.sequence

	x := &modelTx{tx: tx, blocks: map[uint32]uint32{}, unmined: true}
	n := rapid.IntRange(1, modelMaxInOut).Draw(m.t, "outputs")

	for range n {
		o := &modelOutput{isData: rapid.IntRange(0, 5).Draw(m.t, "data") == 5}
		script, satoshis := modelLockingScript, total/uint64(2*n)

		if o.isData {
			script, satoshis = modelDataScript, 0
		}

		tx.AddOutput(&bt.Output{Satoshis: satoshis, LockingScript: script})
		x.outputs = append(x.outputs, o)
	}

	return x
}

func (m *modelMachine) nameTx(x *modelTx) {
	x.name = fmt.Sprintf("T%d", len(m.names)+1)
	m.names[x.hash()] = x.name
}

func (m *modelMachine) insert(x *modelTx) {
	m.live[x.hash()] = x
	m.order = append(m.order, x.hash())
}

func (m *modelMachine) remove(h chainhash.Hash) {
	delete(m.live, h)
	m.order = slices.DeleteFunc(m.order, func(o chainhash.Hash) bool { return o == h })
}

// recordSpend marks the parents' outputs as spent by x in a call made at height.
func (m *modelMachine) recordSpend(x *modelTx, inputs []modelInput, height uint32) {
	h := x.hash()

	for i, in := range inputs {
		o := in.p.outputs[in.vout]
		o.spender = &h
		o.input = i
		o.spentAt = height
	}
}

func (m *modelMachine) spendAndCreate(what string, ctx context.Context, tx *bt.Tx, height uint32, opts ...utxostore.CreateOption) ([]*utxostore.Spend, error) {
	var spends []*utxostore.Spend

	err := m.call(what, func() (err error) {
		_, spends, err = m.store.SpendAndCreate(ctx, tx, height, opts...)
		return err
	})

	return spends, err
}

// ahead draws the height of a block, up to 4 above the tip: blockHeight lags during block processing.
// rapid draws the first of a list most often, so the lists here lead with the telling values.
func (m *modelMachine) ahead() uint32 {
	return m.height + rapid.SampledFrom([]uint32{4, 0, 3, 1, 2}).Draw(m.t, "ahead")
}

// minedInfo draws the block of a record created already mined, and returns the height to call with,
// which is the next height whether or not it is mined.
func (m *modelMachine) minedInfo(x *modelTx, mined bool) (uint32, []utxostore.CreateOption) {
	call := m.height + 1
	if !mined {
		return call, nil
	}

	m.blockID++
	height := m.ahead() + 1 // from the call's height up to 4 above it
	// Created with WithMinedBlockInfo is the one way a record is born mined (utxo_data_model.md, states table).
	x.blocks[m.blockID] = height
	x.unmined = false

	// See KnownDifferences.BornMinedIgnoresBlockHeight.
	dataOnly := !slices.ContainsFunc(x.outputs, func(o *modelOutput) bool { return !o.isData })
	if m.b.Differences.BornMinedIgnoresBlockHeight && dataOnly && height > call {
		x.bornCall = call
	}

	return call, []utxostore.CreateOption{utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID: m.blockID, BlockHeight: height, OnLongestChain: true,
	})}
}

func describeMined(x *modelTx, call uint32) string {
	if len(x.blocks) == 0 {
		return "mined=false"
	}

	return fmt.Sprintf("mined in block %d at height %d by a call at %d", blockIDs(x)[0], x.highestBlock(), call)
}

// create adds a transaction whose input is outside the store.
func (m *modelMachine) create() {
	if len(m.live) >= modelMaxLive {
		m.t.Skip("full")
	}

	x := m.build([]modelInput{{}})
	height, opts := m.minedInfo(x, rapid.Bool().Draw(m.t, "mined"))
	opts = append(opts, utxostore.WithCreateOnly())
	m.nameTx(x)
	m.op("create", "%s %s outputs=%s", x.name, describeMined(x, height), describeOutputs(x))

	// A new record is readable and unspent (utxo_data_model.md states table; tests.CreateReturnsWrittenState).
	_, err := m.spendAndCreate("SpendAndCreate", m.ctx, x.tx, height, opts...)
	require.NoError(m.r, err, "create of %s failed", x.name)
	m.insert(x)
}

func describeOutputs(x *modelTx) string {
	s := make([]byte, len(x.outputs))
	for i, o := range x.outputs {
		s[i] = 'u'
		if o.isData {
			s[i] = 'd'
		}
	}

	return string(s)
}

func (m *modelMachine) spend() {
	if len(m.live) >= modelMaxLive {
		m.t.Skip("full")
	}

	pool := m.spendable()
	if len(pool) == 0 {
		m.t.Skip("nothing spendable")
	}

	m.spendInputs(m.draw(pool, rapid.IntRange(1, modelMaxInOut).Draw(m.t, "inputs"), "input"))
}

// spendAll spends every spendable output of one record. Only a fully spent record can be pruned,
// so this is what brings the pruner and the replay rule work.
func (m *modelMachine) spendAll() {
	if len(m.live) >= modelMaxLive {
		m.t.Skip("full")
	}

	pool := m.spendable()
	parent := pick(m, "parent", pool).p
	m.spendInputs(slices.DeleteFunc(pool, func(in modelInput) bool { return in.p != parent }))
}

func (m *modelMachine) spendInputs(inputs []modelInput) {
	x := m.build(inputs)
	height, opts := m.minedInfo(x, rapid.IntRange(0, 4).Draw(m.t, "minedChild") == 4)
	m.nameTx(x)
	m.op("spend", "%s spends %s %s outputs=%s", x.name, m.describe(inputs), describeMined(x, height), describeOutputs(x))

	_, err := m.spendAndCreate("SpendAndCreate", m.ctx, x.tx, height, opts...)
	require.NoError(m.r, err, "spend of spendable outputs was refused")
	m.recordSpend(x, inputs, height)
	m.insert(x)
}

// The reasons a spend of one input can be refused (tests.SpendErrorTypes, tests.Freeze,
// tests.SetLockedBehavior, tests.SetConflictingBehavior).
var modelRefusals = []struct {
	name string
	err  error
	code errors.ERR
}{
	{"missing", errors.ErrTxNotFound, errors.ERR_TX_NOT_FOUND},
	{"frozen", errors.ErrFrozen, errors.ERR_UTXO_FROZEN},
	{"conflicting", errors.ErrTxConflicting, errors.ERR_TX_CONFLICTING},
	{"locked", errors.ErrTxLocked, errors.ERR_TX_LOCKED},
	{"spent", errors.ErrSpent, errors.ERR_UTXO_SPENT},
}

// refusalOf is the class of one input's own error: its top-level code, as the validator's
// spendConflicts reads it. It is "" for no error and for an error of no known kind.
func refusalOf(err error) string {
	var own *errors.Error

	if err == nil || !errors.As(err, &own) {
		return ""
	}

	for _, refusal := range modelRefusals {
		if own.Code() == refusal.code {
			return refusal.name
		}
	}

	return ""
}

// requireInputClasses checks what errors.Is answers on one refused input's Err. own is that
// input's class, later the classes of the inputs refused after it.
func (m *modelMachine) requireInputClasses(target string, err error, first bool, own string, later []string, obstacles map[string]bool) {
	for _, refusal := range modelRefusals {
		matches := errors.Is(err, refusal.err)

		if !m.b.Differences.InputErrorsChained {
			// An input's Err describes that input only (utxo.Store SpendAndCreate).
			require.False(m.r, matches && !obstacles[refusal.name], "input %s answers as %s, which is not true of it: %v", target, refusal.name, err)
			continue
		}

		if matches {
			require.True(m.r, refusal.name == own || slices.Contains(later, refusal.name), "input %s answers as %s, which is neither its own class nor that of an input refused after it: %v", target, refusal.name, err)
			continue
		}

		require.False(m.r, first && slices.Contains(later, refusal.name), "the first refused input %s does not answer as %s, the class of a later one, so InputErrorsChained is out of date: %v", target, refusal.name, err)
	}
}

// obstacles is what is really in the way of a spend of in by spender.
func (m *modelMachine) obstacles(in modelInput, spender chainhash.Hash) map[string]bool {
	found := map[string]bool{}

	if in.p == nil || m.live[in.p.hash()] == nil {
		found["missing"] = true
		return found
	}

	o := in.p.outputs[in.vout]
	if o.frozen {
		found["frozen"] = true
	}

	if in.p.conflicting {
		found["conflicting"] = true
	}

	if in.p.locked {
		found["locked"] = true
	}

	if o.spender != nil && *o.spender != spender {
		found["spent"] = true
	}

	return found
}

// requireRefused checks the answer to a spend that must be refused, and what it leaves behind.
func (m *modelMachine) requireRefused(x *modelTx, inputs []modelInput, spends []*utxostore.Spend, err error) {
	require.Error(m.r, err, "a spend that must be refused was accepted: %s spends %s", x.name, m.describe(inputs))
	require.Len(m.r, spends, len(inputs), "refused spend of %s returned the wrong number of spends: %v", x.name, err)

	first := slices.IndexFunc(spends, func(s *utxostore.Spend) bool { return s.Err != nil })
	require.GreaterOrEqual(m.r, first, 0, "a refused spend reported no input error: %v", err)

	classes := make([]string, len(spends))
	for i, s := range spends {
		classes[i] = refusalOf(s.Err)
	}

	// With PerInputSpends, siblings may stay spent by this transaction when an input is reported
	// locked and none is reported spent by another, frozen or conflicting: only a permanent failure
	// ends the lock exclusion, and a missing parent can still arrive (tests.PartialSpendRollbackFor,
	// "transient lock plus an unwinnable failure still rolls back"; hasUnwinnableFailure in
	// stores/utxo/sql/spend_rollback.go).
	locked := slices.Contains(classes, "locked")
	mayKeepSiblings := m.b.SpendModel == PerInputSpends && locked &&
		!slices.ContainsFunc(classes, func(c string) bool { return c == "spent" || c == "frozen" || c == "conflicting" })

	if slices.Contains(classes, "missing") {
		if locked {
			m.stats.kinds["(refused: missing with a lock)"]++
		} else {
			m.stats.kinds["(refused: missing without a lock)"]++
		}
	}

	for i, s := range spends {
		obstacles := m.obstacles(inputs[i], x.hash())
		target := m.describe(inputs[i : i+1])

		refusal := classes[i]

		// A parent that is locked and whose output another spent: the answer a store with LockedHidesSpent gives.
		if m.b.Differences.LockedHidesSpent && len(obstacles) == 2 && obstacles["locked"] && obstacles["spent"] {
			require.Equal(m.r, "locked", refusal, "locked and spent input %s did not answer ErrTxLocked, so LockedHidesSpent is out of date: %v", target, s.Err)
		}

		if s.Err == nil {
			// Every input is applied and answered on its own (PerInputSpends).
			require.False(m.r, m.b.SpendModel == PerInputSpends && len(obstacles) > 0, "input %s reported no error although %v is in the way", target, obstacles)

			continue
		}

		require.NotEmpty(m.r, refusal, "input %s was refused with an error of no known kind: %v", target, s.Err)
		require.True(m.r, obstacles[refusal], "input %s was refused as %s, which is not true of it: %v", target, refusal, s.Err)
		m.requireInputClasses(target, s.Err, i == first, refusal, slices.DeleteFunc(slices.Clone(classes[i+1:]), func(c string) bool { return c == "" }), obstacles)

		if refusal != "locked" {
			continue
		}

		// Callers read ErrTxLocked as "try again later", so it must not hide a permanent obstacle (AtomicSpends comment, tests.go).
		permanent := len(obstacles) - 1
		if m.b.Differences.LockedHidesSpent && obstacles["spent"] {
			permanent--
		}

		require.Zero(m.r, permanent, "input %s was refused as locked although it also has a permanent obstacle %v", target, obstacles)
	}

	m.requireNoRecord(x, "a refused spend left a record")

	// In every other refusal nothing is left behind (tests.PartialSpendRollback), which the compare
	// after this operation checks.
	if !mayKeepSiblings {
		return
	}

	h := x.hash()

	for i, in := range inputs {
		if in.p == nil || m.live[in.p.hash()] == nil || in.p.outputs[in.vout].spender != nil || in.p.outputs[in.vout].frozen {
			continue
		}

		got := m.spenderOf(in.p, in.vout)
		if got == nil {
			continue
		}

		require.Equal(m.r, x.name, m.name(got), "a lock refusal left %s spent by another transaction", m.describe(inputs[i:i+1]))

		sp := m.spendOf(in.p, in.vout)
		sp.SpendingData = spend.NewSpendingData(&h, i)
		m.must("Unspend", func() error { return m.store.Unspend(m.ctx, []*utxostore.Spend{sp}) })
		m.stats.kinds["(siblings left by a lock refusal)"]++
	}
}

func (m *modelMachine) requireNoRecord(x *modelTx, why string) {
	h := x.hash()
	err := m.call("Get", func() error {
		_, err := m.store.Get(m.ctx, &h)
		return err
	})
	require.ErrorIs(m.r, err, errors.ErrTxNotFound, "%s: %s", why, x.name)
}

// badSpend submits a spend with at least one input that must be refused.
func (m *modelMachine) badSpend() {
	blocked := m.outputs(func(p *modelTx, o *modelOutput) bool {
		return o.spender != nil || o.frozen || p.locked || p.conflicting
	})
	// An outpoint with no record: never created, or pruned.
	missing := []modelInput{{}}
	for _, p := range m.pruned {
		for vout, o := range p.outputs {
			if !o.isData {
				missing = append(missing, modelInput{p, vout})
			}
		}
	}

	pool := blocked
	if len(blocked) == 0 || rapid.IntRange(0, 3).Draw(m.t, "useMissing") == 3 {
		pool = missing
	}

	bad := pick(m, "bad", pool)
	good := m.draw(m.spendable(), rapid.IntRange(0, 2).Draw(m.t, "goodInputs"), "good")

	// A second bad input, so two kinds of refusal can meet in one call: a lock beside a missing
	// parent among them.
	if rapid.Bool().Draw(m.t, "secondBad") {
		others := slices.DeleteFunc(slices.Clone(blocked), func(in modelInput) bool { return in == bad })
		if len(others) == 0 || rapid.Bool().Draw(m.t, "secondMissing") {
			others = []modelInput{{}}
		}

		good = append(good, pick(m, "second", others))
	}

	at := rapid.IntRange(0, len(good)).Draw(m.t, "badAt")
	inputs := slices.Insert(good, at, bad)
	x := m.build(inputs)
	m.nameTx(x)
	m.op("badSpend", "%s spends %s", x.name, m.describe(inputs))

	spends, err := m.spendAndCreate("SpendAndCreate", m.ctx, x.tx, m.height+1)
	m.requireRefused(x, inputs, spends, err)
}

// ownInputs is the inputs of x, and whether every parent is live and records x as the spender.
func (m *modelMachine) ownInputs(x *modelTx) (inputs []modelInput, intact bool) {
	intact = true

	for _, in := range x.tx.Inputs {
		p := m.live[*in.PreviousTxIDChainHash()]
		if p == nil {
			intact = false
			continue
		}

		o := p.outputs[in.PreviousTxOutIndex]
		if o.spender == nil || *o.spender != x.hash() {
			intact = false
		}

		inputs = append(inputs, modelInput{p, int(in.PreviousTxOutIndex)})
	}

	return inputs, intact && len(inputs) > 0
}

// repeatable is the transactions whose spends can be repeated and must succeed. A per-input store
// tests a parent's flags before the spender (PerInputSpends comment).
func (m *modelMachine) repeatable() []*modelTx {
	return m.transactions(func(x *modelTx) bool {
		inputs, intact := m.ownInputs(x)
		if !intact {
			return false
		}

		for _, in := range inputs {
			if m.b.SpendModel == PerInputSpends && (in.p.locked || in.p.conflicting) {
				return false
			}
		}

		return true
	})
}

func (m *modelMachine) respend() {
	x := pick(m, "respend", m.repeatable())
	inputs, _ := m.ownInputs(x)
	m.op("respend", "%s spends %s again", x.name, m.describe(inputs))
	x.touched = true

	// Repeating a spend succeeds and changes nothing (tests.SpendIdempotent).
	_, err := m.spendAndCreate("SpendAndCreate", m.ctx, x.tx, m.height+1, utxostore.WithSpendOnly())
	require.NoError(m.r, err, "repeating the spend of %s was refused", x.name)
}

// respendBesideThief repeats a spend while a second transaction claims one of the same outputs.
// The owner wins whatever the order (stores/utxo/sql/respend_competing_claim_test.go).
func (m *modelMachine) respendBesideThief() {
	x := pick(m, "owner", m.repeatable())
	inputs, _ := m.ownInputs(x)
	stolen := pick(m, "stolen", inputs)
	thiefFirst := rapid.Bool().Draw(m.t, "thiefFirst")
	x.touched = true

	// Each round meets in one batch or not, by time, so the pair is submitted a few times.
	for range 4 {
		thief := m.build([]modelInput{stolen})
		m.nameTx(thief)
		m.op("respendBesideThief", "%s spends %s again beside %s, which spends %s, thiefFirst=%v", x.name, m.describe(inputs), thief.name, m.describe([]modelInput{stolen}), thiefFirst)

		var (
			thiefSpends            []*utxostore.Spend
			ownerDone, thiefDone   <-chan error
			height                 = m.height + 1
			startOwner, startThief func()
		)

		startOwner = func() {
			ownerDone = m.start(func() error {
				_, _, err := m.store.SpendAndCreate(m.ctx, x.tx, height, utxostore.WithSpendOnly())
				return err
			})
		}
		startThief = func() {
			thiefDone = m.start(func() (err error) {
				_, thiefSpends, err = m.store.SpendAndCreate(m.ctx, thief.tx, height)
				return err
			})
		}

		if thiefFirst {
			startThief()
			startOwner()
		} else {
			startOwner()
			startThief()
		}

		ownerErr := m.await("the owner's SpendAndCreate", ownerDone)
		thiefErr := m.await("the second spender's SpendAndCreate", thiefDone)

		require.NoError(m.r, ownerErr, "the owner's repeated spend was refused beside a double spend")
		m.requireRefused(thief, []modelInput{stolen}, thiefSpends, thiefErr)
	}
}

func (m *modelMachine) spendOf(p *modelTx, vout int) *utxostore.Spend {
	h := p.hash()
	utxoHash, err := util.UTXOHashFromOutput(&h, p.tx.Outputs[vout], uint32(vout))
	require.NoError(m.r, err)

	return &utxostore.Spend{TxID: &h, Vout: uint32(vout), UTXOHash: utxoHash}
}

func (m *modelMachine) getSpend(p *modelTx, vout int) *utxostore.SpendResponse {
	sp := m.spendOf(p, vout)

	var response *utxostore.SpendResponse

	m.must("GetSpend", func() (err error) {
		response, err = m.store.GetSpend(m.ctx, sp)
		return err
	})

	return response
}

func (m *modelMachine) spenderOf(p *modelTx, vout int) *chainhash.Hash {
	r := m.getSpend(p, vout)
	if r.SpendingData == nil {
		return nil
	}

	return r.SpendingData.TxID
}

// staleUnspend asks to reverse a spend for a transaction that does not own it.
func (m *modelMachine) staleUnspend() {
	in := pick(m, "stale", m.outputs(func(*modelTx, *modelOutput) bool { return true }))
	stranger := chainhash.HashH([]byte("stranger"))
	sp := m.spendOf(in.p, in.vout)
	sp.SpendingData = spend.NewSpendingData(&stranger, 0)
	m.op("staleUnspend", "%s", m.describe([]modelInput{in}))

	// Only the recorded spender can reverse a spend (utxo.Store Unspend; sql_unspend_ownership_test.go).
	m.must("Unspend", func() error { return m.store.Unspend(m.ctx, []*utxostore.Spend{sp}) })
}

func (m *modelMachine) mine() {
	candidates := m.transactions(func(x *modelTx) bool { return !x.conflicting })
	if len(candidates) == 0 {
		m.t.Skip("nothing to mine")
	}

	first := rapid.IntRange(0, len(candidates)-1).Draw(m.t, "first")
	var chosen []*modelTx

	for i, x := range candidates {
		if i == first || rapid.Bool().Draw(m.t, "alsoMine") {
			chosen = append(chosen, x)
		}
	}

	m.mineRecords(chosen, rapid.IntRange(0, 3).Draw(m.t, "fork") < 3)
}

func (m *modelMachine) mineRecords(chosen []*modelTx, onLongest bool) {
	height := m.ahead()
	m.blockID++
	id := m.blockID

	hashes := make([]*chainhash.Hash, len(chosen))
	names := make([]string, len(chosen))

	for i, x := range chosen {
		hashes[i] = x.tx.TxIDChainHash()
		names[i] = x.name
	}

	m.op("mine", "%s in block %d at height %d onLongestChain=%v", strings.Join(names, " "), id, height, onLongest)

	var got map[chainhash.Hash][]uint32

	m.must("SetMinedMulti", func() (err error) {
		got, err = m.store.SetMinedMulti(m.ctx, hashes, utxostore.MinedBlockInfo{BlockID: id, BlockHeight: height, OnLongestChain: onLongest})
		return err
	})

	for _, x := range chosen {
		x.touched = true

		// The record gains the block and is unlocked (two_phase_commit.md; utxo.Store SetMinedMulti "marked and unlocked").
		x.blocks[id] = height
		x.locked = false

		// On the longest chain it is no longer unmined (utxo_data_model.md, states table).
		if onLongest {
			x.unmined = false
		}

		// Every hash is returned with this block id (utxo.Store SetMinedMulti postcondition) and those it had (tests.SetMined).
		require.ElementsMatch(m.r, blockIDs(x), got[x.hash()], "SetMinedMulti returned the wrong block ids for %s", x.name)
	}
}

func blockIDs(x *modelTx) []uint32 {
	ids := make([]uint32, 0, len(x.blocks))
	for id := range x.blocks {
		ids = append(ids, id)
	}

	slices.Sort(ids)

	return ids
}

func (m *modelMachine) unmine() {
	x := pick(m, "unmine", m.transactions(func(x *modelTx) bool { return len(x.blocks) > 0 }))
	id := pick(m, "block", blockIDs(x))
	height := x.blocks[id]
	m.op("unmine", "%s out of block %d", x.name, id)

	// A block is un-mined because it is invalid, so it is not on the longest chain.
	m.must("SetMinedMulti", func() error {
		_, err := m.store.SetMinedMulti(m.ctx, []*chainhash.Hash{x.tx.TxIDChainHash()}, utxostore.MinedBlockInfo{BlockID: id, BlockHeight: height, UnsetMined: true})
		return err
	})

	delete(x.blocks, id)
	x.touched = true

	// With no block left it is unmined again (utxo_data_model.md: Mined to Unlocked & Unmined). With
	// one left the flag stays as it was (stores/utxo/sql/sql.go
	// setMinedMultiChunk, "UnsetMined path").
	if len(x.blocks) == 0 {
		x.unmined = true
	}

	m.adoptAfterUnmine(x)
}

// adoptAfterUnmine reads the locked flag, which no comment or conformance test settles after an
// un-mine, and holds the store to it. Nothing else is taken from the store.
func (m *modelMachine) adoptAfterUnmine(x *modelTx) {
	data := m.get(x)[0]

	if x.locked != data.Locked {
		m.stats.kinds["(adopted locked after unmine)"]++
	}

	x.locked = data.Locked
}

func (m *modelMachine) markLongest() {
	on := rapid.Bool().Draw(m.t, "on")
	candidates := m.transactions(func(x *modelTx) bool { return !on || len(x.blocks) > 0 })
	if on {
		candidates = prefer(candidates, func(x *modelTx) bool { return x.unmined }) // the mark that changes something
	}

	m.mark(pick(m, "mark", candidates), on)
}

func (m *modelMachine) mark(x *modelTx, on bool) {
	m.op("markLongest", "%s onLongestChain=%v", x.name, on)

	m.must("MarkTransactionsOnLongestChain", func() error {
		return m.store.MarkTransactionsOnLongestChain(m.ctx, []chainhash.Hash{x.hash()}, on)
	})

	// Marking clears unmined, unmarking sets it (utxo.Store MarkTransactionsOnLongestChain).
	x.unmined = !on
	x.touched = true
}

// reorg moves one record to another block: off the longest chain, into a block that is not yet on
// it, then onto it. Only this last mark stamps a delete height with no block in the call.
func (m *modelMachine) reorg() {
	x := pick(m, "reorg", prefer(m.transactions(func(x *modelTx) bool { return !x.conflicting }), (*modelTx).fullySpent))
	if !x.unmined {
		m.mark(x, false)
	}

	m.mineRecords([]*modelTx{x}, false)
	m.mark(x, true)
}

func (m *modelMachine) freeze() {
	x := pick(m, "freeze", m.outputs(func(_ *modelTx, o *modelOutput) bool { return o.spender == nil }))
	o := x.p.outputs[x.vout]
	sp := []*utxostore.Spend{m.spendOf(x.p, x.vout)}

	// An unspent output can be frozen and unfrozen (tests.Freeze).
	if o.frozen {
		m.op("unfreeze", "%s", m.describe([]modelInput{x}))
		m.must("UnFreezeUTXOs", func() error { return m.store.UnFreezeUTXOs(m.ctx, sp, m.set) })
	} else {
		m.op("freeze", "%s", m.describe([]modelInput{x}))
		m.must("FreezeUTXOs", func() error { return m.store.FreezeUTXOs(m.ctx, sp, m.set) })
	}

	o.frozen = !o.frozen
}

func (m *modelMachine) setLocked() {
	x := pick(m, "lock", m.list())
	value := !x.locked
	m.op("setLocked", "%s %v", x.name, value)

	// The lock is set and cleared on request (tests.SetLockedBehavior).
	m.must("SetLocked", func() error { return m.store.SetLocked(m.ctx, []chainhash.Hash{x.hash()}, value) })
	x.locked = value
	x.touched = true
}

// family is x and every spending descendant, level by level, and whether all of them have a record.
func (m *modelMachine) family(x *modelTx) (levels [][]*modelTx, whole bool) {
	visited := map[chainhash.Hash]bool{x.hash(): true}

	for level := []*modelTx{x}; len(level) > 0; {
		levels = append(levels, level)

		var next []*modelTx

		for _, p := range level {
			for _, o := range p.outputs {
				if o.spender == nil || visited[*o.spender] {
					continue
				}

				visited[*o.spender] = true

				child := m.live[*o.spender]
				if child == nil {
					return levels, false
				}

				next = append(next, child)
			}
		}

		level = next
	}

	return levels, true
}

func (m *modelMachine) parentsRecorded(x *modelTx) bool {
	for _, in := range x.tx.Inputs {
		if m.live[*in.PreviousTxIDChainHash()] == nil {
			return false
		}
	}

	return true
}

func (m *modelMachine) markConflicting() {
	x := pick(m, "conflicting", m.transactions(func(x *modelTx) bool {
		if !x.unmined || len(x.blocks) > 0 || x.conflicting {
			return false
		}

		// A descendant whose own record is gone has no contract, so that family is not generated.
		_, whole := m.family(x)

		return whole
	}))
	levels, _ := m.family(x)
	m.op("markConflicting", "%s", x.name)

	for _, level := range levels {
		for _, member := range level {
			member.touched = true
		}
	}

	err := m.call("MarkConflictingRecursively", func() error {
		_, _, err := utxostore.MarkConflictingRecursively(m.ctx, m.store, []chainhash.Hash{x.hash()})
		return err
	})

	// It and every spending descendant become conflicting, level by level (stores/utxo/process_conflicting.go).
	for _, level := range levels {
		if m.b.Differences.ConflictingNeedsParentRecord && slices.ContainsFunc(level, func(x *modelTx) bool { return !m.parentsRecorded(x) }) {
			require.Error(m.r, err, "marking a family with an unrecorded parent succeeded, so ConflictingNeedsParentRecord is out of date")
			return
		}

		for _, member := range level {
			member.conflicting = true
		}
	}

	require.NoError(m.r, err, "marking %s conflicting failed", x.name)
}

func (m *modelMachine) preserve() {
	x := pick(m, "preserve", prefer(m.list(), (*modelTx).dueForDeletion))
	until := m.height + rapid.SampledFrom([]uint32{1, 2, 3, 12}).Draw(m.t, "for")
	m.op("preserve", "%s until %d", x.name, until)

	m.must("PreserveTransactions", func() error {
		return m.store.PreserveTransactions(m.ctx, []chainhash.Hash{x.hash()}, until)
	})

	x.touched = true

	// Renewed if already preserved, else preserved only if due ("PRUNE-ELIGIBILITY GATE", sql.go
	// PreserveTransactions). The gate reads the delete stamp, which SetLocked (same file) clears when
	// locking, so nothing is claimed for a locked record that was not already preserved.
	if x.preserveUntil != 0 || (x.dueForDeletion() && !x.locked) {
		x.preserveUntil = until
	}
}

func (m *modelMachine) setHeight(height uint32) {
	m.height = height
	m.must("SetBlockState", func() error { return m.store.SetBlockState(height, 1_700_000_000+height) })
}

func (m *modelMachine) advance() {
	blocks := uint32(rapid.IntRange(1, 9).Draw(m.t, "blocks"))
	m.op("advance", "%d blocks", blocks)
	m.setHeight(m.height + blocks)
}

// prefer narrows the choice to the records that pass ok, when there are any.
func prefer(records []*modelTx, ok func(*modelTx) bool) []*modelTx {
	if some := slices.DeleteFunc(slices.Clone(records), func(x *modelTx) bool { return !ok(x) }); len(some) > 0 {
		return some
	}

	return records
}

// nearDue prunes at or just short of the height at which a mined record falls due, where a delete
// height that is a few blocks short shows.
func (m *modelMachine) nearDue() {
	retention := m.set.GetUtxoStoreSpentDeleteRetention()
	short := rapid.SampledFrom([]uint32{1, 2, 0, 3}).Draw(m.t, "short")
	x := pick(m, "due", prefer(m.transactions(func(x *modelTx) bool {
		return len(x.blocks) > 0 && x.highestBlock()+retention > m.height+short
	}), (*modelTx).dueForDeletion))
	height := x.highestBlock() + retention - short
	m.op("nearDue", "prune at %d, %d short of when %s falls due", height, short, x.name)
	m.setHeight(height)
	m.pruneNow()
}

func (m *modelMachine) prune() {
	m.op("prune", "at %d", m.height)
	m.pruneNow()
}

func (m *modelMachine) pruneNow() {
	m.must("ProcessExpiredPreservations", func() error { return m.store.ProcessExpiredPreservations(m.ctx, m.height) })
	m.must("Prune", func() error {
		_, err := m.pruner.Prune(m.ctx, m.height, "model")
		return err
	})

	retention := m.set.GetUtxoStoreSpentDeleteRetention()

	for _, x := range m.list() {
		h := x.hash()
		err := m.call("Get", func() error {
			_, err := m.store.Get(m.ctx, &h)
			return err
		})

		preservedUntil := x.preserveUntil
		if preservedUntil <= m.height {
			x.preserveUntil = 0
		}

		// The height a mined record falls due at. With bornCall set the call's height counts too.
		due := x.highestBlock() + retention
		if x.bornCall != 0 {
			due = min(due, x.bornCall+retention)
		}

		if err == nil {
			// Left alone since create, such a record must go at the height the store stamped
			// (KnownDifferences.BornMinedIgnoresBlockHeight).
			require.False(m.r, x.bornCall != 0 && !x.touched && m.height >= x.bornCall+retention,
				"%s is still there at %d, so the store now honours the block height and BornMinedIgnoresBlockHeight should go", x.name, m.height)

			continue
		}

		require.ErrorIs(m.r, err, errors.ErrTxNotFound, "read of %s after a prune", x.name)
		// A preserved record is not pruned below its height (utxo.Store PreserveTransactions).
		require.False(m.r, m.height < preservedUntil, "pruned while preserved: %s is preserved until %d, pruned at %d", x.name, preservedUntil, m.height)

		// Only a conflicting record, or one fully spent, mined and not unmined, is deleted, and the
		// latter not before it falls due (tests.MinedThenSpendAllPrunes;
		// ProcessExpiredPreservations comment "set means safe to delete").
		if !x.conflicting {
			require.True(m.r, x.fullySpent() && len(x.blocks) > 0 && !x.unmined,
				"pruned a record that is still needed: %s fullySpent=%v blocks=%v unmined=%v", x.name, x.fullySpent(), blockIDs(x), x.unmined)
			require.GreaterOrEqual(m.r, m.height, due, "pruned too early: %s outputs=%s was mined at %d, retention %d, pruned at %d",
				x.name, describeOutputs(x), x.highestBlock(), retention, m.height)

			if m.height < x.highestBlock()+retention {
				m.stats.kinds["(data-only, born mined ahead, pruned before its block falls due)"]++
			}
		}

		m.run.ops = append(m.run.ops, fmt.Sprintf("  pruned %s", x.name))
		m.pruned = append(m.pruned, x)
		m.remove(h)
	}
}

func (m *modelMachine) drain() {
	if rapid.IntRange(0, 2).Draw(m.t, "drain") < 2 {
		m.t.Skip("drain less often than the rest")
	}

	m.drainNow()
}

// drainNow prunes far past every retention and preservation.
func (m *modelMachine) drainNow() {
	m.op("drain", "advance 100 and prune, 3 times")

	for range 3 {
		m.setHeight(m.height + 100)
		m.pruneNow()
	}

	for _, x := range m.list() {
		// An unlock recomputes the delete height (docs/topics/stores/utxo.md, clear-stuck-flags), so
		// nothing keeps a mined, fully spent, unlocked record.
		require.False(m.r, len(x.blocks) > 0 && !x.unmined && x.fullySpent() && !x.conflicting && !x.locked,
			"never pruned: %s is mined in %v, fully spent and on the longest chain at tip %d", x.name, blockIDs(x), m.height)
	}
}

// replay submits a transaction again after the pruner removed it.
func (m *modelMachine) replay() {
	height := m.height + 1
	age := utxostore.HistoricalSpendAge(m.set.GetUtxoStoreBlockHeightRetention())

	// It must be refused when a parent is gone, or a live parent recorded the spend at least age
	// below the incoming height (stores/utxo/rollback_set.go). Otherwise nothing is promised.
	x := pick(m, "replay", func() (out []*modelTx) {
		for _, x := range m.pruned {
			known, refused := false, false

			for _, in := range x.tx.Inputs {
				parent := *in.PreviousTxIDChainHash()
				if _, ok := m.names[parent]; !ok {
					refused = true
					continue
				}

				known = true

				p := m.live[parent]
				if p == nil {
					refused = true
					continue
				}

				o := p.outputs[in.PreviousTxOutIndex]
				if o.spender != nil && *o.spender == x.hash() && height-min(height, o.spentAt) >= age {
					refused = true
				}
			}

			if known && refused {
				out = append(out, x)
			}
		}

		return out
	}())

	m.op("replay", "pruned %s", x.name)

	_, err := m.spendAndCreate("SpendAndCreate", m.ctx, x.tx, height)
	require.Error(m.r, err, "replay of a pruned transaction was accepted: %s", x.name)
	m.requireNoRecord(x, "a refused replay left a record")
}

// deleteLeaf takes a transaction out again, as a failed submission does.
func (m *modelMachine) deleteLeaf() {
	leaves := m.transactions(func(x *modelTx) bool {
		return len(x.blocks) == 0 && !slices.ContainsFunc(x.outputs, func(o *modelOutput) bool { return o.spender != nil || o.frozen })
	})
	// A preserved parent that gets an output back is one its expiry must not stamp.
	x := pick(m, "delete", prefer(leaves, func(x *modelTx) bool {
		return slices.ContainsFunc(x.tx.Inputs, func(in *bt.Input) bool {
			p := m.live[*in.PreviousTxIDChainHash()]
			return p != nil && p.preserveUntil != 0
		})
	}))
	h := x.hash()
	m.op("deleteLeaf", "%s", x.name)

	var spends []*utxostore.Spend

	for vin, in := range x.tx.Inputs {
		if m.live[*in.PreviousTxIDChainHash()] == nil {
			continue
		}

		utxoHash, err := util.UTXOHashFromInput(in)
		require.NoError(m.r, err)

		spends = append(spends, &utxostore.Spend{
			TxID: in.PreviousTxIDChainHash(), Vout: in.PreviousTxOutIndex, UTXOHash: utxoHash,
			SpendingData: spend.NewSpendingData(&h, vin),
		})
	}

	// Delete then Unspend restores the parents (tests.DeleteThenUnspendRestoresParent).
	m.must("Delete", func() error { return m.store.Delete(m.ctx, &h) })

	if len(spends) > 0 {
		m.must("Unspend", func() error { return m.store.Unspend(m.ctx, spends) })
	}

	for _, p := range m.list() {
		for _, o := range p.outputs {
			if o.spender != nil && *o.spender == h {
				o.spender = nil
			}
		}
	}

	m.remove(h)
}

func (m *modelMachine) open() {
	m.must("Open", func() (err error) {
		m.store, err = m.b.Open(m.ctx, m.set)
		return err
	})
	m.must("Pruner", func() (err error) {
		m.pruner, err = m.b.Pruner(m.store)
		return err
	})
	m.setHeight(m.height)
}

func (m *modelMachine) close() {
	if m.store == nil {
		return
	}

	store := m.store
	m.store = nil
	m.must("Close", func() error { return store.Close(m.ctx) })
}

// reopen restarts the store: everything is as it was.
func (m *modelMachine) reopen() {
	m.op("reopen", "close and open")
	m.close()
	m.open()
}

// rival submits two transactions that share an output at once: one wins, and the loser is refused
// and leaves nothing (tests.SpendErrorTypes "double spend").
func (m *modelMachine) rival() {
	if len(m.live) >= modelMaxLive {
		m.t.Skip("full")
	}

	pool := m.spendable()
	shared := pick(m, "shared", pool)
	pool = slices.DeleteFunc(pool, func(in modelInput) bool { return in == shared })

	var (
		txs    [2]*modelTx
		inputs [2][]modelInput
		spends [2][]*utxostore.Spend
		done   [2]<-chan error
	)

	for i := range txs {
		extra := m.draw(pool, rapid.IntRange(0, 1).Draw(m.t, "extra"), "extraInput")
		pool = slices.DeleteFunc(pool, func(in modelInput) bool { return slices.Contains(extra, in) })
		inputs[i] = slices.Insert(extra, rapid.IntRange(0, len(extra)).Draw(m.t, "sharedAt"), shared)
		txs[i] = m.build(inputs[i])
		m.nameTx(txs[i])
	}

	m.op("rival", "%s spends %s, %s spends %s", txs[0].name, m.describe(inputs[0]), txs[1].name, m.describe(inputs[1]))

	height := m.height + 1

	for i := range txs {
		done[i] = m.start(func() (err error) {
			_, spends[i], err = m.store.SpendAndCreate(m.ctx, txs[i].tx, height)
			return err
		})
	}

	errs := [2]error{m.await("rival SpendAndCreate", done[0]), m.await("rival SpendAndCreate", done[1])}
	require.NotEqual(m.r, errs[0] == nil, errs[1] == nil, "two rivals for one output: want exactly one winner, got %v and %v", errs[0], errs[1])

	winner, loser := 0, 1
	if errs[1] == nil {
		winner, loser = 1, 0
	}

	m.recordSpend(txs[winner], inputs[winner], height)
	m.insert(txs[winner])
	m.requireRefused(txs[loser], inputs[loser], spends[loser], errs[loser])
}

// cancelled gives up on a call part way and always repeats it. Between the two nothing is judged,
// since a batch can commit after the caller gave up (stores/utxo/spend_and_create.go,
// SequentialSpendAndCreate comment).
func (m *modelMachine) cancelled() {
	if len(m.live) >= modelMaxLive {
		m.t.Skip("full")
	}

	pool := m.spendable()
	if len(pool) == 0 {
		m.t.Skip("nothing spendable")
	}

	inputs := m.draw(pool, rapid.IntRange(1, modelMaxInOut).Draw(m.t, "inputs"), "input")
	x := m.build(inputs)
	deadline := time.Duration(rapid.IntRange(0, 6000).Draw(m.t, "microseconds")) * time.Microsecond
	m.nameTx(x)
	m.op("cancel", "%s spends %s under a %s deadline, then again", x.name, m.describe(inputs), deadline)

	ctx, cancel := context.WithTimeout(m.ctx, deadline)
	_, first := m.spendAndCreate("cancelled SpendAndCreate", ctx, x.tx, m.height+1)

	cancel()

	if first != nil {
		m.stats.kinds["(cancel: first call failed)"]++
	}

	_, err := m.spendAndCreate("repeated SpendAndCreate", m.ctx, x.tx, m.height+1)
	if err != nil {
		require.ErrorIs(m.r, err, errors.ErrTxExists, "the repeat of a cancelled call failed: %s", x.name)
	}

	m.recordSpend(x, inputs, m.height+1)
	m.insert(x)
}

// get reads records at once, so that they share the store's read batch.
func (m *modelMachine) get(records ...*modelTx) []*meta.Data {
	data := make([]*meta.Data, len(records))
	done := make([]<-chan error, len(records))

	for i, x := range records {
		h := x.hash()
		done[i] = m.start(func() (err error) {
			data[i], err = m.store.Get(m.ctx, &h, fields.BlockIDs, fields.Locked, fields.Conflicting, fields.UnminedSince)
			return err
		})
	}

	for i, x := range records {
		require.NoError(m.r, m.await("Get", done[i]), "record is gone: %s", x.name)
	}

	return data
}

// check compares every live record, and the store's lists, with the model.
func (m *modelMachine) check() {
	unmined, conflicting := []string{}, []string{}

	records := m.list()
	data := m.get(records...)

	for i, x := range records {
		data := data[i]
		require.Equal(m.r, x.locked, data.Locked, "locked flag differs: %s", x.name)
		require.Equal(m.r, x.conflicting, data.Conflicting, "conflicting flag differs: %s", x.name)
		require.Equal(m.r, x.unmined, data.UnminedSince != 0, "unmined differs: %s, unminedSince %d, blocks %v", x.name, data.UnminedSince, blockIDs(x))
		require.ElementsMatch(m.r, blockIDs(x), data.BlockIDs, "block ids differ: %s", x.name)

		if x.unmined {
			unmined = append(unmined, x.name)
		}

		if x.conflicting {
			conflicting = append(conflicting, x.name)
		}

		for vout, o := range x.outputs {
			if o.isData {
				continue
			}

			r := m.getSpend(x, vout)

			if o.frozen {
				// A frozen output reports FROZEN (tests.Freeze).
				if !x.locked && !x.conflicting {
					require.Equal(m.r, int(utxostore.Status_FROZEN), r.Status, "frozen output is not reported frozen: %s:%d", x.name, vout)
				}

				continue
			}

			var got *chainhash.Hash
			if r.SpendingData != nil {
				got = r.SpendingData.TxID
			}

			require.Equal(m.r, m.name(o.spender), m.name(got), "spender differs: %s:%d", x.name, vout)

			if got != nil {
				require.Equal(m.r, o.input, r.SpendingData.Vin, "spending input differs: %s:%d", x.name, vout)
			}
		}
	}

	var hashes []chainhash.Hash

	m.must("QueryOldUnminedTransactions", func() (err error) {
		hashes, err = m.store.QueryOldUnminedTransactions(m.ctx, 1<<31)
		return err
	})
	require.ElementsMatch(m.r, unmined, m.hashNames(hashes), "the unmined query differs from the unmined records")

	var indexed bool

	m.must("ConflictingTxHashes", func() (err error) {
		hashes, indexed, err = m.store.ConflictingTxHashes(m.ctx)
		return err
	})

	if indexed {
		require.ElementsMatch(m.r, conflicting, m.hashNames(hashes), "the conflicting index differs from the conflicting records")
	}
}

func (m *modelMachine) hashNames(hashes []chainhash.Hash) []string {
	names := make([]string, len(hashes))
	for i := range hashes {
		names[i] = m.name(&hashes[i])
	}

	return names
}

type modelActions func(m *modelMachine) map[string]func()

// RandomOperations runs operations one at a time, so each has one right answer and a failure
// shrinks. The one pair it submits together has the same right answer in either order.
func RandomOperations(t *testing.T, b ModelBackend) {
	// Picked from scans: each of the first five runs failed on a patch in
	// stores/utxo/sql/testdata/mutants, and the last reaches a repeat under a locked or conflicting
	// parent and an un-mine that changes the locked flag. Pick new ones when the generator changes.
	runModel(t, b, 80, []uint64{110, 134, 93, 67, 54, 81}, func(m *modelMachine) map[string]func() {
		return map[string]func(){
			"advance":            m.advance,
			"advance2":           m.advance,
			"badSpend":           m.badSpend,
			"badSpend2":          m.badSpend,
			"create":             m.create,
			"deleteLeaf":         m.deleteLeaf,
			"drain":              m.drain,
			"freeze":             m.freeze,
			"markConflicting":    m.markConflicting,
			"markLongest":        m.markLongest,
			"mine":               m.mine,
			"mine2":              m.mine,
			"nearDue":            m.nearDue,
			"preserve":           m.preserve,
			"prune":              m.prune,
			"prune2":             m.prune,
			"reorg":              m.reorg,
			"reopen":             m.reopen,
			"replay":             m.replay,
			"respend":            m.respend,
			"respendBesideThief": m.respendBesideThief,
			"setLocked":          m.setLocked,
			"spend":              m.spend,
			"spend2":             m.spend,
			"spendAll":           m.spendAll,
			"spendAll2":          m.spendAll,
			"staleUnspend":       m.staleUnspend,
			"unmine":             m.unmine,
		}
	})
}

// RandomRaces runs rival spends and calls given up part way, whose outcome depends on timing.
func RandomRaces(t *testing.T, b ModelBackend) {
	runModel(t, b, 20, []uint64{16}, func(m *modelMachine) map[string]func() {
		return map[string]func(){
			"advance": m.advance,
			"cancel":  m.cancelled,
			"cancel2": m.cancelled,
			"create":  m.create,
			"drain":   m.drain,
			"mine":    m.mine,
			"prune":   m.prune,
			"rival":   m.rival,
			"rival2":  m.rival,
			"spend":   m.spend,
		}
	})
}

type modelFailure struct {
	seed uint64 // the seed that found it; a shorter run of the same check comes from shrinking it
	run  modelRun
}

// modelStats is what one backend's test did.
type modelStats struct {
	seeds    int
	runs     int
	ops      int
	kinds    map[string]int
	first    *modelFailure
	shortest *modelFailure
}

func (s *modelStats) failed(seed uint64, run *modelRun) {
	f := &modelFailure{seed: seed, run: *run}

	if s.first == nil {
		s.first = f
	}

	if s.shortest == nil || len(run.ops) < len(s.shortest.run.ops) {
		s.shortest = f
	}
}

// modelSeedFlagGiven is read before this file sets any flag, since setting one marks it as given.
var modelSeedFlagGiven = sync.OnceValue(func() (given bool) {
	flag.Visit(func(f *flag.Flag) {
		given = given || f.Name == "rapid.seed" || f.Name == "rapid.failfile"
	})

	return given
})

func setModelFlag(t *testing.T, name, value string) {
	previous := flag.Lookup(name).Value.String()

	require.NoError(t, flag.Set(name, value))
	t.Cleanup(func() { require.NoError(t, flag.Set(name, previous)) })
}

// runModel runs fixed seeds, or, with ModelBudgetEnv set, random seeds until percent of the budget
// is used.
func runModel(t *testing.T, b ModelBackend, percent int, seeds []uint64, actions modelActions) {
	seedGiven := modelSeedFlagGiven()

	var budget time.Duration

	if value := os.Getenv(ModelBudgetEnv); value != "" {
		d, err := time.ParseDuration(value)
		require.NoError(t, err, "%s is not a duration", ModelBudgetEnv)
		require.Positive(t, d, "%s must be positive", ModelBudgetEnv)

		budget = d * time.Duration(percent) / 100
	}

	// A fixed seed is one run, a random seed is 10. rapid cuts both flags under -short, which would
	// leave a fixed seed no run at all, so they are scaled back up.
	checks, steps := 1, modelSteps
	if budget > 0 && !seedGiven {
		checks = 10
	}

	if testing.Short() {
		checks, steps = checks*5, steps*2
	}

	setModelFlag(t, "rapid.checks", fmt.Sprint(checks))
	setModelFlag(t, "rapid.steps", fmt.Sprint(steps))
	setModelFlag(t, "rapid.nofailfile", "true")

	shrinkTime, err := time.ParseDuration(flag.Lookup("rapid.shrinktime").Value.String())
	require.NoError(t, err)
	setModelFlag(t, "rapid.shrinktime", min(shrinkTime, 30*time.Second).String())

	stats := &modelStats{kinds: map[string]int{}}
	start := time.Now()

	// Deferred, because rapid ends the test's goroutine on a failure.
	defer func() { reportModel(t, b.Package, stats, time.Since(start), budget > 0) }()

	chunk := func(seed uint64) {
		stats.seeds++
		invocation := uint64(0)

		var found *uint64 // the first failing seed; later runs of this check replay and shrink it

		rapid.Check(t, func(rt *rapid.T) {
			// The seed of the n-th run of a check, as rapid steps it.
			runSeed := seed + invocation*(invocation+1)/2
			if found != nil {
				runSeed = *found
			}

			invocation++
			stats.runs++

			defer func() {
				if rt.Failed() && found == nil {
					found = &runSeed
				}
			}()

			runOnce(rt, b, stats, runSeed, actions)
		})
	}

	switch {
	case seedGiven:
		seed, err := flagSeed()
		require.NoError(t, err)
		chunk(seed)
	case budget == 0:
		for _, seed := range seeds {
			setModelFlag(t, "rapid.seed", fmt.Sprint(seed))
			chunk(seed)
		}
	default:
		for seed := uint64(time.Now().UnixNano()); time.Since(start) < budget; seed += 1_000_003 {
			setModelFlag(t, "rapid.seed", fmt.Sprint(seed))
			chunk(seed)
		}
	}
}

func flagSeed() (seed uint64, err error) {
	_, err = fmt.Sscan(flag.Lookup("rapid.seed").Value.String(), &seed)
	return seed, err
}

func runOnce(rt *rapid.T, b ModelBackend, stats *modelStats, seed uint64, actions modelActions) {
	run := &modelRun{}

	defer func() {
		if run.failure != "" {
			stats.failed(seed, run)
		}
	}()

	recorder := &modelRecorder{t: rt, run: run}

	set := *b.Settings
	set.GlobalBlockHeightRetention = rapid.SampledFrom([]uint32{4, 10}).Draw(rt, "retention")
	set.UtxoStore.BlockHeightRetentionAdjustment = 0
	set.UtxoStore.UnminedTxRetention = 2
	set.UtxoStore.SpendBatcherDurationMillis = 1
	set.UtxoStore.StoreBatcherDurationMillis = 1
	set.UtxoStore.GetBatcherDurationMillis = 1
	set.UtxoStore.LockedBatcherDurationMillis = 1
	set.UtxoStore.GetBatcherSize = rapid.SampledFrom([]int{1, 50}).Draw(rt, "getBatch")
	// Spends must be able to share a batch, which drain mode prevents.
	set.BatcherDrainMode = false
	set.Pruner.UTXODefensiveEnabled = false // the production default

	params := *set.ChainCfgParams
	params.Checkpoints = nil
	params.GenesisActivationHeight = 100
	set.ChainCfgParams = &params

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := &modelMachine{
		t: rt, r: recorder, ctx: ctx, b: b, set: &set, stats: stats, run: run,
		live: map[chainhash.Hash]*modelTx{}, names: map[chainhash.Hash]string{}, height: modelStartHeight,
	}
	run.ops = append(run.ops, fmt.Sprintf("settings: retention %d, get batch %d, start height %d", set.GlobalBlockHeightRetention, set.UtxoStore.GetBatcherSize, m.height))

	require.NoError(recorder, b.Reset(), "reset")

	// Close on the way out of a failed run; its own failure must not replace the run's.
	defer func() {
		cancel() // a hung call would keep its locks into the next run

		// A failed run can leave calls behind that still use the store. If one hangs, the store stays open.
		idle := make(chan struct{})

		go func() {
			m.calls.Wait()
			close(idle)
		}()

		select {
		case <-idle:
		case <-time.After(modelCallTimeout):
			return
		}

		if m.store != nil {
			store := m.store
			m.store = nil
			done := m.start(func() error { return store.Close(context.Background()) })

			select {
			case err := <-done:
				if err != nil {
					rt.Logf("close after a failed run: %v", err)
				}
			case <-time.After(modelCallTimeout):
			}
		}
	}()

	m.open()

	repeat := map[string]func(*rapid.T){"": func(*rapid.T) { m.check() }}
	for name, action := range actions(m) {
		repeat[name] = func(*rapid.T) { action() }
	}

	rt.Repeat(repeat)
	m.drainNow()
	m.close()
}

func reportModel(t *testing.T, pkg string, stats *modelStats, elapsed time.Duration, timed bool) {
	kinds := make([]string, 0, len(stats.kinds))
	for k, n := range stats.kinds {
		kinds = append(kinds, fmt.Sprintf("%s=%d", k, n))
	}

	sort.Strings(kinds)
	t.Logf("model %s: seeds=%d runs=%d operations=%d elapsed=%s %s", t.Name(), stats.seeds, stats.runs, stats.ops, elapsed.Round(time.Millisecond), strings.Join(kinds, " "))

	if stats.first == nil {
		return
	}

	pattern := "^" + strings.ReplaceAll(t.Name(), "/", "$/^") + "$"
	env := "SETTINGS_CONTEXT=test "

	if timed {
		env += ModelBudgetEnv + "=" + os.Getenv(ModelBudgetEnv) + " "
	}

	t.Logf("failed with seed %d; rerun: %sgo test -tags testtxmetacache -run '%s' %s -rapid.seed=%d", stats.first.seed, env, pattern, pkg, stats.first.seed)
	t.Log("a seed may not reproduce the failure, because the store batches by time")
	t.Logf("first failing run, %d operations:\n%s", len(stats.first.run.ops), strings.Join(stats.first.run.ops, "\n"))
	t.Logf("shortest failing run (seed %d), %d operations:\n%s", stats.shortest.seed, len(stats.shortest.run.ops), strings.Join(stats.shortest.run.ops, "\n"))

	// The first assertion again: rapid drops its text when a replay does not fail the same way.
	t.Errorf("%s", stats.first.run.failure)
}
