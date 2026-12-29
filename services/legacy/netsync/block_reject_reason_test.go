package netsync

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/stretchr/testify/require"
)

// gobdkVerdict builds a transaction verdict the way scriptVerifierGoBDK does (bdkCause in
// services/validator): a TX_INVALID link with validator.ErrMsgInvalidTx wrapping a TX_INVALID
// link whose message is GoBDK's text, a bitcoin-sv reason or a script error sentence.
func gobdkVerdict(text string) error {
	return errors.NewTxInvalidError(validator.ErrMsgInvalidTx, errors.New(errors.ERR_TX_INVALID, "%s", text))
}

// gobdkPolicy builds a GoBDK refusal classed as policy (mapBDKValidationError's policy branch).
func gobdkPolicy(text string) error {
	return errors.NewTxInvalidError(validator.ErrMsgInvalidTx,
		errors.NewTxPolicyError("transaction is not standard", errors.New(errors.ERR_TX_POLICY, "%s", text)))
}

// inBlock wraps a transaction verdict as block validation does on the legacy route
// (ValidateBlockWithOptions, "block contains invalid transactions").
func inBlock(txErr error) error {
	return errors.NewBlockInvalidError("[ValidateBlock][x] block contains invalid transactions", txErr)
}

func TestBlockRejectReason(t *testing.T) {
	const scriptFailure = "Script evaluated without error but finished with a false/empty top stack element"

	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"nil":                        {nil, "block rejected"},
		"unclassified block verdict": {errors.NewBlockInvalidError("this block is not one we can take"), "block rejected"},
		"not a verdict at all":       {errors.NewProcessingError("merkle root does not match header's"), "block rejected"},
		"corrupt, not invalid":       {errors.NewBlockCorruptError("[BLOCK][x] merkle root does not match"), "block rejected"},

		// A reason a validator reports after ": ".
		"gobdk duplicate inputs":        {gobdkVerdict("bad-txns-inputs-duplicate"), "bad-txns-inputs-duplicate"},
		"gobdk reason inside a block":   {inBlock(gobdkVerdict("bad-txns-in-belowout")), "bad-txns-in-belowout"},
		"coinbase rule, real shape":     {errors.NewBlockInvalidError("[BLOCK][%s] coinbase breaks a transaction rule: %s", "x", "bad-txns-vout-empty"), "bad-txns-vout-empty"},
		"coinbase finality, real shape": {errors.NewBlockInvalidError("[BLOCK][%s] coinbase is not final: %s", "x", "bad-txns-nonfinal"), "bad-txns-nonfinal"},
		"innermost reason wins":         {errors.NewBlockInvalidError("outer: bad-cb-amount", gobdkVerdict("bad-txns-in-belowout")), "bad-txns-in-belowout"},
		// The delimiter that ends one word is the one that starts the next. The old pattern consumed
		// it, so the second word was never seen: icellan's example lost its reason altogether, and
		// a reason directly before another one hid the inner one.
		"review example, '...: outer: reason'": {errors.NewBlockInvalidError("outer: bad-txns-in-belowout"), "bad-txns-in-belowout"},
		"a reason directly before another":     {errors.NewBlockInvalidError("bad-cb-amount: bad-txns-in-belowout"), "bad-txns-in-belowout"},
		"a reason then a comma":                {errors.NewBlockInvalidError("x: bad-cb-height, then more"), "bad-cb-height"},
		"a reason then a paren":                {errors.NewBlockInvalidError("(x: bad-cb-height)"), "bad-cb-height"},
		"a word in running text":               {errors.NewBlockInvalidError("saw bad-cb-amount in a field"), "block rejected"},
		"a word inside a longer token":         {gobdkVerdict("xbad-cb-amountx"), "block rejected"},
		"a word with a capital after":          {gobdkVerdict("bad-cb-amountX"), "block rejected"},
		"a dash word not ours":                 {inBlock(gobdkVerdict("bad-txns-too-many-sigops")), "block rejected"},

		// The legacy pipeline's own body checks.
		"merkle root mismatch":         {errors.NewBlockInvalidError("merkle root does not match header's", errors.ErrBlockBodyMismatch), "bad-txnmrklroot"},
		"merkle root mismatch, hashes": {errors.NewBlockInvalidError("[pipelineBlockSink][x] merkle root " + strings.Repeat("ab", 32) + " does not match header's " + strings.Repeat("cd", 32)), "bad-txnmrklroot"},
		"merkle root mentioned":        {errors.NewBlockInvalidError("merkle root accumulated for subtree 3"), "block rejected"},
		"mutated merkle tree":          {errors.NewBlockInvalidError("[blockStreamBuilder] block contains duplicate transaction aa (CVE-2012-2459)", errors.ErrBlockBodyMismatch), "bad-txns-duplicate"},
		"no transactions at all":       {errors.NewBlockInvalidError("[blockTxStream] block has no transactions, not even a coinbase", errors.ErrBlockBodyMismatch), "bad-cb-missing"},
		"a transaction that recurs":    {errors.NewBlockInvalidError("a second copy repeats a transaction"), "block rejected"},

		// Teranode's own block checks, by phrase.
		"duplicate inputs, our text":  {errors.NewBlockInvalidError("[validOrderAndBlessed][x][a:1]:2 transaction aa has duplicate inputs"), "bad-txns-inputs-duplicate"},
		"hash above target":           {errors.NewBlockInvalidError("[ValidateBlock][x] block does not meet target difficulty: boom"), "high-hash"},
		"wrong bits":                  {errors.NewBlockInvalidError("[ValidateBlock][x] block has incorrect difficulty bits: got 1, expected 2"), "bad-diffbits"},
		"invalid parent":              {errors.NewBlockInvalidError("[ValidateBlock][x] parent block is invalid"), "bad-prevblk"},
		"not a coinbase":              {errors.NewBlockInvalidError("[BLOCK][x] block coinbase tx is not a valid coinbase tx"), "bad-cb-missing"},
		"coinbase length":             {errors.NewBlockInvalidError("[BLOCK][x] bad coinbase length"), "bad-cb-length"},
		"bip34 height":                {errors.NewBlockInvalidError("[BLOCK][x] block height in coinbase tx (7) does not match block height in block header (8)"), "bad-cb-height"},
		"bip34 unreadable":            {errors.NewBlockInvalidError("[BLOCK][x] error extracting coinbase height: short"), "bad-cb-height"},
		"coinbase pays too much":      {errors.NewBlockInvalidError("[checkBlockRewardAndFees][x] coinbase output (9) is greater than the fees + block subsidy (8)"), "bad-cb-amount"},
		"time too new":                {errors.NewBlockInvalidError("[BLOCK][x] block timestamp is more than two hours in the future"), "time-too-new"},
		"time too old":                {errors.NewBlockInvalidError("block timestamp 1 is not after median time past of last 11 blocks 2"), "time-too-old"},
		"second coinbase":             {inBlock(errors.NewTxInvalidError("coinbase transactions are not supported")), "bad-tx-coinbase"},
		"phrase on a tx verdict only": {errors.NewTxInvalidError("[BLOCK][x] bad coinbase length"), "block rejected"},

		// The immature coinbase spend, by code and by phrase.
		"immature coinbase, by code":   {inBlock(errors.NewTxInvalidError("[CheckStoredTxAtHeight][x] input 0", errors.NewTxCoinbaseImmatureError("spends a coinbase output mined at 1, spendable from 101"))), "bad-txns-premature-spend-of-coinbase"},
		"immature coinbase, by phrase": {inBlock(errors.NewTxInvalidError("[Validate][x] spends a coinbase output not yet mature at height 5: y")), "bad-txns-premature-spend-of-coinbase"},

		// A script failure GoBDK reports.
		"script failure in a block":  {inBlock(gobdkVerdict(scriptFailure)), "blk-bad-inputs"},
		"script failure, tx verdict": {gobdkVerdict(scriptFailure), "blk-bad-inputs"},
		"policy refusal is not":      {inBlock(gobdkPolicy(scriptFailure)), "block rejected"},
		"a sentence not from gobdk":  {inBlock(errors.NewTxInvalidError("some other check", errors.New(errors.ERR_TX_INVALID, "%s", scriptFailure))), "block rejected"},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, BlockRejectReason(tc.err))
		})
	}
}

// The GoBDK shape the tests build renders as production does: TX_INVALID (31), not the
// UNKNOWN (0) a foreign error gets.
func TestBlockRejectReason_GoBDKShapeRendersAsProduction(t *testing.T) {
	require.Contains(t, gobdkVerdict("bad-txns-inputs-duplicate").Error(),
		validator.ErrMsgInvalidTx+" -> TX_INVALID (31): bad-txns-inputs-duplicate")
}

// The answer is only ever the closed vocabulary or the generic reason: error text, which can hold
// node-internal detail and peer-supplied data, is never passed on.
func TestBlockRejectReason_NeverLeaksErrorText(t *testing.T) {
	secret := "/var/lib/teranode/secret.dat 10.1.2.3 txid-deadbeef"
	got := BlockRejectReason(errors.NewBlockInvalidError("failed to read " + secret))
	require.Equal(t, "block rejected", got)

	for _, err := range []error{
		errors.NewBlockInvalidError("merkle root " + secret),
		gobdkVerdict("bad-txns-in-belowout " + secret),
		inBlock(gobdkVerdict(secret)),
	} {
		got := BlockRejectReason(err)
		require.NotContains(t, got, "secret")
		_, known := blockRejectReasons[got]
		require.True(t, known || got == defaultBlockRejectReason, got)
		require.LessOrEqual(t, len(got), 111, "bitcoin-sv truncates a reject reason to 111 bytes")
	}
}

// Every string of the vocabulary survives a round trip, and all are lower-case dash words that fit
// the reference's 111-byte reject reason limit.
func TestBlockRejectReasons_Vocabulary(t *testing.T) {
	require.Len(t, blockRejectReasons, 34)

	for reason := range blockRejectReasons {
		require.LessOrEqual(t, len(reason), 111)
		require.Equal(t, reason, BlockRejectReason(gobdkVerdict(reason)))
	}
}

// Every phrase maps to a string of the vocabulary, and the order is safe: no phrase holds an
// earlier one, which would make it unreachable.
func TestBlockRejectPhrases_Table(t *testing.T) {
	for i, p := range blockRejectPhrases {
		_, ok := blockRejectReasons[p.reason]
		require.True(t, ok, "%q maps to %q, which is not in the vocabulary", p.phrase, p.reason)
		require.NotEmpty(t, p.producers, p.phrase)

		for _, earlier := range blockRejectPhrases[:i] {
			require.NotContains(t, p.phrase, earlier.phrase, "%q can never be reached after %q", p.phrase, earlier.phrase)
		}
	}
}

// TestBlockRejectPhrases_ComeFromTheirProducers ties the phrase table to the code that produces
// each message: every phrase must still be in a string literal inside every function named for
// it. Rewording a message, or moving it to another function, fails here instead of quietly
// turning its reason into "block rejected".
func TestBlockRejectPhrases_ComeFromTheirProducers(t *testing.T) {
	root := repoRoot(t)
	literals := map[phraseProducer][]string{}

	for _, p := range blockRejectPhrases {
		for _, producer := range p.producers {
			if _, ok := literals[producer]; !ok {
				literals[producer] = stringLiteralsIn(t, filepath.Join(root, producer.file), producer.function)
			}

			found := false

			for _, lit := range literals[producer] {
				if strings.Contains(lit, p.phrase) {
					found = true
					break
				}
			}

			require.True(t, found, "%s %s no longer says %q, which maps to %s: update blockRejectPhrases",
				producer.file, producer.function, p.phrase, p.reason)
		}
	}
}

// repoRoot is the directory holding go.mod, found from this package's directory.
func repoRoot(t *testing.T) string {
	t.Helper()

	dir, err := os.Getwd()
	require.NoError(t, err)

	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}

		parent := filepath.Dir(dir)
		require.NotEqual(t, dir, parent, "go.mod not found")
		dir = parent
	}
}

// stringLiteralsIn returns every string literal in the bodies of the functions or methods named
// function in file. It fails the test when there is no such function.
func stringLiteralsIn(t *testing.T, file, function string) []string {
	t.Helper()

	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
	require.NoError(t, err)

	var (
		lits  []string
		found bool
	)

	for _, decl := range parsed.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != function || fn.Body == nil {
			continue
		}

		found = true

		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if s, err := strconv.Unquote(lit.Value); err == nil {
					lits = append(lits, s)
				}
			}

			return true
		})
	}

	require.True(t, found, "no function %s in %s", function, file)

	return lits
}
