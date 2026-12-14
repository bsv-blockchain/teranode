package utxoset

import (
	"context"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// lit names one parameter of a statement and the value the store writes into the text in its
// place. The value is always one of the store's own integers -- a leaf, a height floor, a flag
// -- formatted here, never a string that came from a caller.
type lit struct {
	param int
	value int64
}

// litBool is lit for a parameter the statement casts to boolean.
func litBool(param int, v bool) lit {
	if v {
		return lit{param: param, value: 1}
	}

	return lit{param: param, value: 0}
}

// scanByDesignSQL turns the pool's planner switches (store.go) back on for the rest of one
// transaction. A statement whose job is to read a whole table or the catalog runs under it, and
// only under it, so the plan each connection caches for its text is made with them on.
const scanByDesignSQL = `SELECT set_config('enable_seqscan', 'on', true),
       set_config('enable_hashjoin', 'on', true),
       set_config('enable_mergejoin', 'on', true)`

// scanByDesign begins the transaction a scanning statement runs in; the caller ends it. Every
// statement run through it is listed by name in TestStorePinsEveryStatementPlan.
func scanByDesign(ctx context.Context, pool *pgxpool.Pool) (pgx.Tx, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}

	if _, err := tx.Exec(ctx, scanByDesignSQL); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))

		return nil, err
	}

	return tx, nil
}

// statementCacheCapacity is how many prepared statements the pool keeps per connection (store.go).
const statementCacheCapacity = 2048

// distinctLeaves returns each leaf of leaves once, in leaf order.
func distinctLeaves(leaves []int16) []int16 {
	var seen [NumLeaves]bool

	out := make([]int16, 0, NumLeaves)

	for _, l := range leaves {
		if !seen[l] {
			seen[l] = true
		}
	}

	for l := range seen {
		if seen[l] {
			out = append(out, int16(l)) //nolint:gosec // l < NumLeaves
		}
	}

	return out
}

// maxLits is the most parameters one statement has written in.
const maxLits = 4

type inlineKey struct {
	n    int
	lits [maxLits]lit
}

// inlineCache holds the texts already built for one statement, keyed by the values written in.
// Leaves are 0..7, the body flag two values and a floor moves once every 288 blocks, so a
// statement has a handful of live texts; the map is cleared rather than left to grow if a
// value ever moved on every call.
type inlineCache struct {
	mu    sync.RWMutex
	texts map[inlineKey]string
}

const maxInlineTexts = 256

var inlineCaches sync.Map // statement text -> *inlineCache

// inline returns stmt with every reference to each listed parameter replaced by its value, and
// the parameters left renumbered from $1 in their original order, so the caller passes only the
// arguments that remain.
//
// The plan cache is the reason. The pool runs every statement on a plan made once per
// connection (store.go), and Postgres can prune partitions from such a plan only by a value in
// the text: a leaf or height floor passed as a parameter is pruned at executor start, after
// every partition has been locked. Written into the text, the leaf and the floor leave the
// other partitions out of the plan, and out of the locks. A floor is aligned to a 288-block
// partition edge, so its text changes about once every 288 blocks and each connection prepares
// it once at the change.
//
// A parameter the text casts to boolean (`$n::boolean`) is written as true or false. Every
// other value is written as a decimal integer. A parameter the text never mentions is a bug in
// the caller and panics, as a missed laneStatement anchor does.
func inline(stmt string, lits ...lit) string {
	if len(lits) == 0 {
		return stmt
	}

	if len(lits) > maxLits {
		panic("utxoset: inline given more than " + strconv.Itoa(maxLits) + " parameters")
	}

	key := inlineKey{n: len(lits)}
	copy(key.lits[:], lits)

	c, ok := inlineCaches.Load(stmt)
	if !ok {
		c, _ = inlineCaches.LoadOrStore(stmt, &inlineCache{texts: make(map[inlineKey]string)})
	}

	cache := c.(*inlineCache) //nolint:forcetypeassert // only *inlineCache is stored

	cache.mu.RLock()
	text, ok := cache.texts[key]
	cache.mu.RUnlock()

	if ok {
		return text
	}

	text = buildInline(stmt, lits)

	cache.mu.Lock()
	if len(cache.texts) >= maxInlineTexts {
		cache.texts = make(map[inlineKey]string)
	}

	cache.texts[key] = text
	cache.mu.Unlock()

	return text
}

// buildInline does inline's rewrite with no cache.
func buildInline(stmt string, lits []lit) string {
	values := make(map[int]int64, len(lits))
	for _, l := range lits {
		if _, dup := values[l.param]; dup {
			panic("utxoset: inline: parameter $" + strconv.Itoa(l.param) + " given twice")
		}

		values[l.param] = l.value
	}

	seen := make(map[int]bool, len(lits))

	var b strings.Builder

	b.Grow(len(stmt))

	for i := 0; i < len(stmt); {
		// A quoted string or a line comment is copied as it stands: a $ inside one is text, not a
		// parameter.
		if end := skipQuotedOrComment(stmt, i); end > i {
			b.WriteString(stmt[i:end])
			i = end

			continue
		}

		if stmt[i] != '$' || i+1 >= len(stmt) || stmt[i+1] < '0' || stmt[i+1] > '9' {
			b.WriteByte(stmt[i])
			i++

			continue
		}

		j := i + 1
		for j < len(stmt) && stmt[j] >= '0' && stmt[j] <= '9' {
			j++
		}

		n, err := strconv.Atoi(stmt[i+1 : j])
		if err != nil {
			panic("utxoset: inline: bad parameter in statement: " + stmt[i:j])
		}

		if v, ok := values[n]; ok {
			seen[n] = true

			if strings.HasPrefix(stmt[j:], "::boolean") {
				b.WriteString(strconv.FormatBool(v != 0))
			} else {
				b.WriteString(strconv.FormatInt(v, 10))
			}
		} else {
			shift := 0

			for p := range values {
				if p < n {
					shift++
				}
			}

			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n - shift))
		}

		i = j
	}

	for p := range values {
		if !seen[p] {
			panic("utxoset: inline: parameter $" + strconv.Itoa(p) + " is not in the statement")
		}
	}

	return b.String()
}

// skipQuotedOrComment returns the end of the single-quoted string or line comment starting at i,
// or i when neither starts there.
func skipQuotedOrComment(stmt string, i int) int {
	switch {
	case stmt[i] == '\'':
		if k := strings.IndexByte(stmt[i+1:], '\''); k >= 0 {
			return i + 1 + k + 1
		}

		return len(stmt)
	case stmt[i] == '-' && i+1 < len(stmt) && stmt[i+1] == '-':
		if k := strings.IndexByte(stmt[i:], '\n'); k >= 0 {
			return i + k
		}

		return len(stmt)
	}

	return i
}
