package netsync

import (
	"regexp"
	"strings"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/validator"
)

// defaultBlockRejectReason is what a peer is told when nothing more specific is known.
const defaultBlockRejectReason = "block rejected"

// blockRejectReasons is the closed vocabulary bitcoin-sv v1.2.3 puts in the reason of the
// reject it sends for an invalid block: the strings of its consensus checks that carry
// REJECT_INVALID (CheckBlock, ContextualCheckBlock, CheckTransaction and
// CheckTxInputs/ConnectBlock). It is the set of answers BlockRejectReason may give, not a list
// of what Teranode produces today: a string here that nothing produces is never chosen, and a
// producer that starts reporting one is passed on without a change here. Left out on purpose:
// bad-blk-ttor (reference code 0, which it sends no reject for), the mempool-only strings
// (bad-txns-too-many-sigops, bad-txns-nonstandard-inputs), and the checkpoint and version
// strings, whose reject codes are not REJECT_INVALID.
var blockRejectReasons = map[string]struct{}{
	"bad-blk-length": {}, "bad-blk-sigops": {}, "bad-cb-amount": {}, "bad-cb-height": {}, "bad-cb-length": {},
	"bad-cb-missing": {}, "bad-diffbits": {}, "bad-prevblk": {}, "bad-tx-coinbase": {}, "bad-txnmrklroot": {},
	"bad-txns-duplicate": {}, "bad-txns-fee-negative": {}, "bad-txns-fee-outofrange": {}, "bad-txn-sigops": {},
	"bad-txns-in-belowout": {}, "bad-txns-nonfinal": {}, "bad-txns-oversize": {}, "bad-txns-vin-empty": {},
	"bad-txns-vout-empty": {}, "bad-txns-vout-negative": {}, "bad-txns-vout-toolarge": {},
	"bad-txns-txouttotal-toolarge": {}, "bad-txns-vout-p2sh": {}, "bad-txns-prevout-null": {},
	"bad-txns-inputs-duplicate": {}, "bad-txns-inputs-missingorspent": {},
	"bad-txns-premature-spend-of-coinbase": {}, "bad-txns-inputvalues-outofrange": {},
	"bad-txns-premature-spend-of-confiscation": {}, "bad-txns-inputs-too-large": {}, "blk-bad-inputs": {},
	"high-hash": {}, "time-too-new": {}, "time-too-old": {},
}

// rejectReasonToken finds a candidate bitcoin-sv reason: a lower-case dash word directly after a
// ": ", which every rendered *errors.Error puts before its message and which GoBDK's verdicts and
// Teranode's own rule checks put before the reason they report ("... -> TX_INVALID (31):
// bad-txns-inputs-duplicate", "coinbase breaks a transaction rule: bad-txns-vout-empty"). The
// word must end at the end of the text, a space, a ':', a ')' or a ','. That character is not
// part of the match, so it can begin the next one; endsReasonToken checks it, because RE2 has
// no lookahead. A word of the vocabulary anywhere else in an error text is not a verdict and is
// not matched.
var rejectReasonToken = regexp.MustCompile(`: ([a-z][a-z0-9-]+)`)

// endsReasonToken reports whether the token that stops at end is a whole word.
func endsReasonToken(text string, end int) bool {
	return end == len(text) || strings.IndexByte(" :),", text[end]) >= 0
}

// merkleMismatch matches the legacy pipeline sink's merkle root check failing, both forms of its
// message (pipelineBlockSink). Block validation's own merkle check says "merkle root does not
// match" with no "header", but it is a BlockCorrupt verdict, which sends no reject.
var merkleMismatch = regexp.MustCompile(`merkle root (?:[0-9a-f]{64} )?does not match header`)

// phraseProducer names a function that produces a phrase of blockRejectPhrases: file is the
// path from the repository root, function the name of the function or method.
type phraseProducer struct{ file, function string }

// blockRejectPhrase maps a fixed message of one of Teranode's own checks to the string
// bitcoin-sv v1.2.3 uses for the same condition. TestBlockRejectPhrases_ComeFromTheirProducers
// fails when the phrase is no longer in a string literal of every producer named here, so
// rewording a message cannot silently send the generic reason instead.
type blockRejectPhrase struct {
	phrase, reason string
	producers      []phraseProducer
}

// blockRejectPhrases is read in order and the first match wins, so a more specific phrase goes
// before a more general one. The bitcoin-sv function that reports the reason is named above
// each row (src/validation.cpp at v1.2.3).
var blockRejectPhrases = []blockRejectPhrase{
	// CheckBlock, CorruptionOrDoS: a transaction repeated in the block (CVE-2012-2459).
	{"CVE-2012-2459", "bad-txns-duplicate", []phraseProducer{
		{"services/legacy/netsync/block_stream_builder.go", "addTx"},
	}},

	// CheckBlock: an empty transaction list.
	{"has no transactions, not even a coinbase", "bad-cb-missing", []phraseProducer{
		{"services/legacy/netsync/block_tx_stream.go", "newBlockTxStream"},
	}},

	// CheckCoinbase: the first transaction is not a coinbase.
	{"block coinbase tx is not a valid coinbase tx", "bad-cb-missing", []phraseProducer{
		{"model/Block.go", "checkCoinbaseRules"},
		{"services/blockvalidation/quick_validate.go", "checkSubtreeBodyBinding"},
	}},
	{"coinbase-only body whose only transaction is not a coinbase", "bad-cb-missing", []phraseProducer{
		{"services/blockvalidation/quick_validate.go", "quickValidateBlock"},
	}},

	// CheckRegularTransaction: a coinbase in any place but the first.
	{"coinbase transactions are not supported", "bad-tx-coinbase", []phraseProducer{
		{"services/validator/TxValidator.go", "ValidateTransaction"},
	}},

	// CheckCoinbase: the coinbase scriptSig is shorter than 2 or longer than 100 bytes.
	{"bad coinbase length", "bad-cb-length", []phraseProducer{
		{"model/Block.go", "checkCoinbaseRules"},
		{"services/blockvalidation/quick_validate.go", "checkQuickValidationCoinbase"},
	}},

	// ContextualCheckBlock: BIP34, the block height at the start of the coinbase scriptSig.
	{"error extracting coinbase height", "bad-cb-height", []phraseProducer{
		{"model/Block.go", "checkCoinbaseRules"},
	}},
	{"does not match block height in block header", "bad-cb-height", []phraseProducer{
		{"model/Block.go", "checkCoinbaseRules"},
	}},

	// ConnectBlock: the coinbase pays more than the fees and the subsidy.
	{"is greater than the fees + block subsidy", "bad-cb-amount", []phraseProducer{
		{"model/Block.go", "checkBlockRewardAndFees"},
	}},

	// CheckTxInputs: a coinbase output spent before it matures.
	{"spends a coinbase output not yet mature", "bad-txns-premature-spend-of-coinbase", []phraseProducer{
		{"services/validator/Validator.go", "validateInternalSpends"},
		{"services/validator/stored_at_height.go", "CheckStoredTxAtHeight"},
	}},

	// ContextualCheckBlockHeader: the timestamp rules.
	{"is more than two hours in the future", "time-too-new", []phraseProducer{
		{"model/Block.go", "checkHeaderContextual"},
	}},
	{"is not after median time past", "time-too-old", []phraseProducer{
		{"model/Block.go", "checkHeaderContextual"},
	}},

	// CheckBlockHeader and ContextualCheckBlockHeader: proof of work and difficulty bits.
	{"does not meet target difficulty", "high-hash", []phraseProducer{
		{"services/blockvalidation/BlockValidation.go", "ValidateBlockWithOptions"},
	}},
	{"incorrect difficulty bits", "bad-diffbits", []phraseProducer{
		{"services/blockvalidation/BlockValidation.go", "ValidateBlockWithOptions"},
	}},

	// AcceptBlockHeader: the parent is known to be invalid.
	{"parent block is invalid", "bad-prevblk", []phraseProducer{
		{"services/blockvalidation/BlockValidation.go", "ValidateBlockWithOptions"},
	}},

	// CheckTransactionCommon: a transaction that spends one output twice.
	{"has duplicate inputs", "bad-txns-inputs-duplicate", []phraseProducer{
		{"model/Block.go", "duplicateInputsError"},
	}},
}

// BlockRejectReason picks the reason of the reject that tells a peer why its block was refused.
// The answer is always one string of the closed vocabulary above or defaultBlockRejectReason,
// never the text of err, which can carry node-internal detail and peer-supplied data.
//
// Only an error that is a verdict on a block or a transaction is read at all; anything else
// keeps the generic reason. Then, in order:
//
//  1. A bitcoin-sv string reported after a ": ", by GoBDK or by Teranode's own rules
//     (model.TxCommonRuleViolation, model.CoinbaseFinalityViolation), is taken from the
//     innermost place it appears: the cause, not a wrapper's context.
//  2. A coinbase spent before it matures is recognised by its error code, as the RPC service's
//     fixedVerdictText recognises it, so both say bad-txns-premature-spend-of-coinbase.
//  3. On a block verdict only, Teranode checks whose messages carry no bitcoin-sv string are
//     mapped by phrase (merkleMismatch, blockRejectPhrases).
//  4. A transaction GoBDK refused for its scripts is blk-bad-inputs, which is what bitcoin-sv
//     says of any script failure in a block (isGoBDKScriptVerdict).
func BlockRejectReason(err error) string {
	if err == nil {
		return defaultBlockRejectReason
	}

	blockVerdict := errors.Is(err, errors.ErrBlockInvalid)
	if !blockVerdict && !errors.Is(err, errors.ErrTxInvalid) {
		return defaultBlockRejectReason
	}

	text := err.Error()

	if reason, ok := innermostReportedReason(text); ok {
		return reason
	}

	if errors.Is(err, errors.ErrTxCoinbaseImmature) {
		return "bad-txns-premature-spend-of-coinbase"
	}

	if blockVerdict {
		if merkleMismatch.MatchString(text) {
			return "bad-txnmrklroot"
		}

		for _, p := range blockRejectPhrases {
			if strings.Contains(text, p.phrase) {
				return p.reason
			}
		}
	}

	if isGoBDKScriptVerdict(err) {
		return "blk-bad-inputs"
	}

	return defaultBlockRejectReason
}

// innermostReportedReason is the last vocabulary word rejectReasonToken finds in text. Error
// renders a chain outermost first, so the last one is the innermost.
func innermostReportedReason(text string) (string, bool) {
	matches := rejectReasonToken.FindAllStringSubmatchIndex(text, -1)
	for i := len(matches) - 1; i >= 0; i-- {
		start, end := matches[i][2], matches[i][3]
		if !endsReasonToken(text, end) {
			continue
		}

		if _, ok := blockRejectReasons[text[start:end]]; ok {
			return text[start:end], true
		}
	}

	return "", false
}

// isGoBDKScriptVerdict reports whether err holds a transaction GoBDK refused for its scripts.
//
// GoBDK gives two kinds of verdict on a transaction (scriptVerifierGoBDK.mapBDKValidationError
// in services/validator): a DoS error, whose text is a bitcoin-sv dash word such as
// bad-txns-inputs-duplicate, and a script error, whose text is bitcoin-sv's ScriptErrorString, a
// sentence. Both arrive as a TX_INVALID link with the message validator.ErrMsgInvalidTx wrapping
// a TX_INVALID link whose message is that text. A refusal GoBDK classes as policy wraps a
// TX_POLICY link there instead, and is not a verdict. So a TX_INVALID cause whose text has a
// space in it is a script failure.
func isGoBDKScriptVerdict(err error) bool {
	var link *errors.Error
	if !errors.As(err, &link) {
		return false
	}

	for link != nil {
		if link.Code() == errors.ERR_TX_INVALID && link.Message() == validator.ErrMsgInvalidTx {
			if cause, ok := link.WrappedErr().(*errors.Error); ok && cause.Code() == errors.ERR_TX_INVALID {
				return strings.ContainsRune(cause.Message(), ' ')
			}
		}

		next, ok := link.WrappedErr().(*errors.Error)
		if !ok {
			return false
		}

		link = next
	}

	return false
}
