package httpimpl

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	bsvpay "github.com/bsv-blockchain/go-bsv-middleware/pkg/middleware"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/asset/repository"
)

const (
	paidStatusFreshness    = 10 * time.Second
	maxStatusPaymentHeader = 96 << 10
	paidStatusObservedAt   = "X-BSV-Outpoint-Observed-At"
)

type paidStatusError string

func (e paidStatusError) Error() string { return string(e) }

const (
	errStatusUncertain   paidStatusError = "payment acknowledgement unavailable"
	errStatusLookup      paidStatusError = "accepted payment awaiting observation"
	errPaymentReused     paidStatusError = "payment already redeemed"
	errStatusExpired     paidStatusError = "paid observation expired"
	errStatusReceiptBusy paidStatusError = "payment is being redeemed"
	errStatusReceiptFull paidStatusError = "too many payments in progress"
)

type paidStatusResponse struct {
	Status    int
	Body      []byte
	CreatedAt time.Time
}

// Redeem serializes concurrent uses of the same Bitcoin payment. It returns an
// existing response only to the same authenticated principal and operation. The
// receipt store stamps completed observations and checks freshness on replays.
type paidStatusReceipts interface {
	Redeem(ctx context.Context, payer, txid, requestHash string, run func(alreadyPaid bool) (paidStatusResponse, error)) (paidStatusResponse, error)
}

// Keep only the bounded response needed to atomically persist the observation.
type paidStatusCapture struct {
	header   http.Header
	Code     int
	Body     bytes.Buffer
	limit    int
	overflow bool
}

func (c *paidStatusCapture) Header() http.Header { return c.header }
func (c *paidStatusCapture) WriteHeader(status int) {
	if c.Code == 0 {
		c.Code = status
	}
}
func (c *paidStatusCapture) Write(p []byte) (int, error) {
	if len(p) > c.limit-c.Body.Len() {
		c.overflow = true
		return 0, errors.NewProcessingError("paid status response exceeded bound")
	}
	if c.Code == 0 {
		c.Code = http.StatusOK
	}
	return c.Body.Write(p)
}

type unfulfilledPayment struct{ response *paidStatusCapture }

func (e *unfulfilledPayment) Error() string { return "payment or lookup was not fulfilled" }

func newPaidUTXOStatusHandler(payee wallet.Interface, price int, receipts paidStatusReceipts, next http.Handler, recordLimit ...int) http.Handler {
	maxRecords := utxoStatusMaxRecords
	if len(recordLimit) != 0 {
		maxRecords = min(maxRecords, recordLimit[0])
	}
	if payee == nil || price <= 0 || receipts == nil || next == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "Paid status unavailable", http.StatusServiceUnavailable)
		})
	}
	// The generic middleware can include a response body in its diagnostic
	// logs. The Asset access log already records route, status and latency.
	privateLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	payment := bsvpay.NewPayment(
		receiptWallet{payee},
		bsvpay.WithPaymentLogger(privateLog),
		bsvpay.WithRequestPriceCalculator(func(*http.Request) (int, error) { return price, nil }),
	).
		HTTPHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			info, err := bsvpay.ShouldGetPaymentInfo(r.Context())
			if err != nil || info == nil || !info.Accepted {
				w.Header().Del("X-BSV-Payment-Satoshis-Paid")
				http.Error(w, "Wallet did not accept the payment", http.StatusBadRequest)
				return
			}
			attempt, ok := r.Context().Value(receiptAttemptKey{}).(*receiptAttempt)
			if !ok {
				http.Error(w, "Missing payment receipt", http.StatusServiceUnavailable)
				return
			}
			attempt.accepted = true
			next.ServeHTTP(w, r)
		}))

	paid := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payer, err := bsvpay.ShouldGetAuthenticatedIdentity(r.Context())
		if err != nil || payer == nil {
			http.Error(w, "Authentication required", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodPost || r.URL.RawQuery != "" || r.URL.ForceQuery {
			http.Error(w, "Invalid status request", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || len(body) == 0 || len(body)%utxosRequestRecordSize != 0 {
			http.Error(w, "Invalid outpoint batch", http.StatusBadRequest)
			return
		}
		if len(body)/utxosRequestRecordSize > maxRecords {
			http.Error(w, "Batch exceeds operator limits", http.StatusRequestEntityTooLarge)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		// NUL-separated fields bind this one paid operation to its payer,
		// exact HTTP target, price and ordered outpoint bytes.
		digest := sha256.New()
		_, _ = fmt.Fprintf(digest, "%s\x00%s\x00%s\x00%d\x00", payer.ToDERHex(), r.Method, r.URL.RequestURI(), price)
		_, _ = digest.Write(body)
		requestHash := hex.EncodeToString(digest.Sum(nil))
		r = r.WithContext(context.WithValue(r.Context(), paidStatusChallengeKey{}, requestHash))
		headers := r.Header.Values("X-BSV-Payment")
		if len(headers) == 0 {
			payment.ServeHTTP(w, r)
			return
		}
		if len(headers) != 1 || len(headers[0]) > maxStatusPaymentHeader {
			http.Error(w, "Invalid payment header", http.StatusBadRequest)
			return
		}

		tx := verifiedStatusPayment(w, r.Context(), headers[0], payee, payer, price)
		if tx == nil {
			return
		}
		txid := tx.TxID().String()

		reply, err := receipts.Redeem(r.Context(), payer.ToDERHex(), txid, requestHash, func(alreadyPaid bool) (paidStatusResponse, error) {
			attempt := &receiptAttempt{txid: txid, label: fmt.Sprintf("utxo-status-%x", sha256.Sum256([]byte(txid+requestHash)))}
			ctx := repository.WithOutpointLogRedaction(context.WithValue(r.Context(), receiptAttemptKey{}, attempt))
			captured := &paidStatusCapture{header: make(http.Header), limit: maxRecords*utxoStatusRecordMaxBytes + 1024}
			if alreadyPaid {
				// A committed acceptance marker authorizes only this payer and batch.
				attempt.accepted = true
				next.ServeHTTP(captured, r.WithContext(ctx))
			} else {
				payment.ServeHTTP(captured, r.WithContext(ctx))
			}
			if attempt.uncertain {
				return paidStatusResponse{}, errStatusUncertain
			}
			if attempt.accepted && (captured.Code != http.StatusOK || captured.overflow || captured.Body.Len() == 0) {
				return paidStatusResponse{}, errStatusLookup
			}
			if attempt.invalidChallenge {
				return paidStatusResponse{}, errStatusExpired
			}

			if captured.overflow {
				return paidStatusResponse{}, errors.NewProcessingError("status response exceeded bound")
			}
			if captured.Code != http.StatusOK {
				return paidStatusResponse{}, &unfulfilledPayment{captured}
			}
			return paidStatusResponse{Status: captured.Code, Body: captured.Body.Bytes()}, nil
		})
		writePaidStatusResponse(w, reply, err, tx.Outputs[0].Satoshis)
	})
	sessions := newPaidStatusSessions(paidStatusSessionLimit, paidStatusSessionIdle, time.Now)
	auth := bsvpay.NewAuth(payee, bsvpay.WithAuthDisallowUnauthenticated(), bsvpay.WithAuthLogger(privateLog), bsvpay.WithAuthSessionManager(sessions)).HTTPHandler(paid)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
		limit := int64(utxosRequestRecordSize * utxoStatusMaxRecords)
		if r.URL.Path == "/.well-known/auth" {
			limit = 64 << 10
		}
		if r.ContentLength > limit || len(r.Header.Get("X-BSV-Payment")) > maxStatusPaymentHeader {
			http.Error(w, "Request too large", http.StatusRequestEntityTooLarge)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		auth.ServeHTTP(w, r)
	})
}

func verifiedStatusPayment(w http.ResponseWriter, ctx context.Context, header string, payee wallet.Interface, payer *ec.PublicKey, price int) *transaction.Transaction {
	// BRC-105 identifies output zero. The price field in the upstream
	// middleware is the quote; independently inspect the actual payment.
	var remittance struct {
		DerivationPrefix, DerivationSuffix string
		Transaction                        []byte
	}
	if err := json.Unmarshal([]byte(header), &remittance); err != nil || len(remittance.DerivationPrefix) > 256 || len(remittance.DerivationSuffix) > 256 || len(remittance.DerivationPrefix) == 0 || len(remittance.DerivationSuffix) == 0 {
		http.Error(w, "Invalid BRC-105 remittance", http.StatusBadRequest)
		return nil
	}

	beef, id, err := transaction.NewBeefFromAtomicBytes(remittance.Transaction)
	if err != nil || id == nil {
		http.Error(w, "Invalid atomic payment BEEF", http.StatusBadRequest)
		return nil
	}
	tx := beef.FindTransactionByHash(id)
	if tx == nil || len(tx.Outputs) == 0 || tx.Outputs[0] == nil || tx.Outputs[0].LockingScript == nil || tx.Outputs[0].Satoshis < uint64(price) {
		http.Error(w, "Insufficient payment", http.StatusBadRequest)
		return nil
	}
	// Refuse a transaction that cannot fund its outputs before allocating a
	// receipt. The payee wallet remains responsible for proofs and scripts.
	if !statusPaymentFunded(beef, tx) {
		http.Error(w, "Unfunded payment", http.StatusBadRequest)
		return nil
	}
	forSelf := true
	key, err := payee.GetPublicKey(ctx, wallet.GetPublicKeyArgs{EncryptionArgs: wallet.EncryptionArgs{
		ProtocolID:   wallet.Protocol{SecurityLevel: wallet.SecurityLevelEveryAppAndCounterparty, Protocol: "3241645161d8"},
		KeyID:        remittance.DerivationPrefix + " " + remittance.DerivationSuffix,
		Counterparty: wallet.Counterparty{Type: wallet.CounterpartyTypeOther, Counterparty: payer}}, ForSelf: &forSelf}, "")
	if err != nil || key == nil || key.PublicKey == nil {
		http.Error(w, "Payment wallet unavailable", http.StatusServiceUnavailable)
		return nil
	}
	address, err := script.NewAddressFromPublicKey(key.PublicKey, true)
	if err != nil {
		http.Error(w, "Payment wallet unavailable", http.StatusServiceUnavailable)
		return nil
	}
	lock, err := p2pkh.Lock(address)
	if err != nil || !bytes.Equal(*lock, *tx.Outputs[0].LockingScript) {
		http.Error(w, "Incorrect payment recipient", http.StatusBadRequest)
		return nil
	}

	return tx
}

func statusPaymentFunded(beef *transaction.Beef, tx *transaction.Transaction) bool {
	const maxSatoshis = 2100000000000000
	var available uint64
	seen := make(map[transaction.Outpoint]struct{}, len(tx.Inputs))
	for _, input := range tx.Inputs {
		if input == nil || input.SourceTXID == nil {
			return false
		}
		point := transaction.Outpoint{Txid: *input.SourceTXID, Index: input.SourceTxOutIndex}
		if _, duplicate := seen[point]; duplicate {
			return false
		}
		seen[point] = struct{}{}
		parent := beef.FindTransactionByHash(input.SourceTXID)
		if parent == nil || uint64(input.SourceTxOutIndex) >= uint64(len(parent.Outputs)) {
			return false
		}
		output := parent.Outputs[input.SourceTxOutIndex]
		if output == nil || output.Satoshis > maxSatoshis-available {
			return false
		}
		available += output.Satoshis
	}
	for _, output := range tx.Outputs {
		if output == nil || output.Satoshis > available {
			return false
		}
		available -= output.Satoshis
	}
	return len(tx.Inputs) != 0
}

func writePaidStatusResponse(w http.ResponseWriter, reply paidStatusResponse, err error, satoshis uint64) {
	var unfinished *unfulfilledPayment
	switch {
	case errors.As(err, &unfinished):
		for k, values := range unfinished.response.Header() {
			for _, v := range values {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(unfinished.response.Code)
		_, _ = w.Write(unfinished.response.Body.Bytes())
		return
	case errors.Is(err, errPaymentReused), errors.Is(err, errStatusExpired):
		http.Error(w, "Payment expired or bound to another request", http.StatusConflict)
		return
	case errors.Is(err, errStatusUncertain), errors.Is(err, errStatusLookup):
		w.Header().Set("Retry-After", "1")
		http.Error(w, "Payment outcome pending. Retry with the same payment.", http.StatusServiceUnavailable)
		return
	case errors.Is(err, errStatusReceiptFull):
		w.Header().Set("Retry-After", "1")
		http.Error(w, "Paid status is busy", http.StatusServiceUnavailable)
		return
	case err != nil:
		http.Error(w, "Payment receipt service unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(paidStatusObservedAt, strconv.FormatInt(reply.CreatedAt.UnixMilli(), 10))
	w.Header().Set("X-BSV-Payment-Satoshis-Paid", strconv.FormatUint(satoshis, 10))
	w.WriteHeader(reply.Status)
	_, _ = w.Write(reply.Body)
}

type receiptAttemptKey struct{}
type receiptAttempt struct {
	txid, label         string
	invalidChallenge    bool
	uncertain, accepted bool
}

// Recording the request-bound label with the wallet payment lets a retry
// recover a wallet acceptance whose acknowledgement or later SQL commit was lost.
type receiptWallet struct{ wallet.Interface }

// BRC-105 leaves the payee's derivation prefix opaque. Keep the standard
// random nonce and HMAC encoding, but scope its BRC-100 key to this authenticated
// request and time window. The transaction therefore binds the operation even if
// the server crashes after accepting payment and before committing any SQL row.
type paidStatusChallengeKey struct{}

const paidStatusEpoch = 5 * time.Minute

func statusChallengeKey(ctx context.Context, now time.Time) (string, error) {
	key, ok := ctx.Value(paidStatusChallengeKey{}).(string)
	if !ok || key == "" {
		return "", errors.NewProcessingError("missing paid status challenge binding")
	}
	return fmt.Sprintf("teranode utxo status %s %d", key, now.Unix()/int64(paidStatusEpoch/time.Second)), nil
}

func (w receiptWallet) CreateHMAC(ctx context.Context, a wallet.CreateHMACArgs, origin string) (*wallet.CreateHMACResult, error) {
	key, err := statusChallengeKey(ctx, time.Now())
	if err != nil {
		return nil, err
	}
	a.KeyID = key
	return w.Interface.CreateHMAC(ctx, a, origin)
}
func (w receiptWallet) VerifyHMAC(ctx context.Context, a wallet.VerifyHMACArgs, origin string) (*wallet.VerifyHMACResult, error) {
	res, err := w.verifyStatusHMAC(ctx, a, origin, time.Now())
	if attempt, ok := ctx.Value(receiptAttemptKey{}).(*receiptAttempt); ok && err == nil && !res.Valid {
		attempt.invalidChallenge = true
	}
	return res, err
}
func (w receiptWallet) verifyStatusHMAC(ctx context.Context, a wallet.VerifyHMACArgs, origin string, now time.Time) (*wallet.VerifyHMACResult, error) {
	// The SDK distinguishes wallet unavailability from an invalid HMAC. Some
	// BRC-100 wallets throw on a mismatch, so compare the payee's MAC directly.
	for _, bucket := range []time.Time{now, now.Add(-paidStatusEpoch)} {
		key, err := statusChallengeKey(ctx, bucket)
		if err != nil {
			return nil, err
		}
		a.KeyID = key
		res, err := w.Interface.CreateHMAC(ctx, wallet.CreateHMACArgs{EncryptionArgs: a.EncryptionArgs, Data: a.Data}, origin)
		if err != nil {
			return nil, err
		}
		if res == nil {
			return nil, errors.NewServiceUnavailableError("payee wallet did not return a MAC")
		}
		if hmac.Equal(a.HMAC[:], res.HMAC[:]) {
			return &wallet.VerifyHMACResult{Valid: true}, nil
		}
	}
	return &wallet.VerifyHMACResult{}, nil
}

func (w receiptWallet) InternalizeAction(ctx context.Context, args wallet.InternalizeActionArgs, origin string) (*wallet.InternalizeActionResult, error) {
	a, ok := ctx.Value(receiptAttemptKey{}).(*receiptAttempt)
	if !ok {
		return nil, errors.NewProcessingError("missing paid request binding")
	}
	// Recover an acceptance after a lost reply or failed database commit.
	accepted, err := w.acceptedAction(ctx, a, origin)
	if err != nil {
		a.uncertain = true
		return nil, err
	}
	if accepted {
		return &wallet.InternalizeActionResult{Accepted: true}, nil
	}
	if err := ctx.Err(); err != nil {
		a.uncertain = true
		return nil, err
	}
	args.Labels = []string{a.label}
	result, err := w.Interface.InternalizeAction(ctx, args, origin)
	if err == nil && result != nil {
		return result, nil
	}
	// A timeout or missing reply is not a refusal. The commit may have
	// succeeded even after the calling client disconnected.
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if accepted, _ := w.acceptedAction(check, a, origin); accepted {
		return &wallet.InternalizeActionResult{Accepted: true}, nil
	}
	a.uncertain = true
	return nil, errStatusUncertain
}

func (w receiptWallet) acceptedAction(ctx context.Context, a *receiptAttempt, origin string) (bool, error) {
	one, includeLabels := uint32(1), true
	rows, err := w.ListActions(ctx, wallet.ListActionsArgs{Labels: []string{a.label}, IncludeLabels: &includeLabels, Limit: &one}, origin)
	if err != nil || rows == nil {
		return false, errors.NewServiceUnavailableError("unable to reconcile the payee wallet receipt")
	}
	if rows.TotalActions != 1 || len(rows.Actions) != 1 {
		return false, nil
	}
	action := rows.Actions[0]
	return action.Txid.String() == a.txid && slices.Contains(action.Labels, a.label) && !action.IsOutgoing &&
		(action.Status == wallet.ActionStatusCompleted || action.Status == wallet.ActionStatusUnproven), nil
}
