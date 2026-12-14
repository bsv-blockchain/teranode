package utxoset

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// inline writes the store's own values into a statement and renumbers what is left, so the
// caller passes only the remaining arguments in their original order.
func TestInline(t *testing.T) {
	cases := []struct {
		name string
		stmt string
		lits []lit
		want string
	}{
		{"leaf and floor", "SELECT 1 WHERE leaf = $1::smallint AND x = ANY($2) AND h >= $3::int AND y = $10",
			[]lit{{1, 5}, {3, 576000}}, "SELECT 1 WHERE leaf = 5::smallint AND x = ANY($1) AND h >= 576000::int AND y = $8"},
		{"boolean", "ON $3::boolean AND a = $1 AND b = $2", []lit{litBool(3, false)}, "ON false::boolean AND a = $1 AND b = $2"},
		{"every reference", "a = $2 OR b = $2 OR c = $1", []lit{{2, 7}}, "a = 7 OR b = 7 OR c = $1"},
		{"quoted and comment text untouched", "SELECT '$1' -- $1 here\n WHERE x = $1 AND y = $2", []lit{{1, 3}},
			"SELECT '$1' -- $1 here\n WHERE x = 3 AND y = $1"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, inline(c.stmt, c.lits...))
			require.Equal(t, c.want, inline(c.stmt, c.lits...), "cached text")
		})
	}

	require.Panics(t, func() { inline("SELECT $1", lit{2, 1}) }, "a parameter the text does not have")
	require.Panics(t, func() { inline("SELECT $1", lit{1, 1}, lit{1, 2}) }, "one parameter given twice")
	require.Equal(t, []int16{0, 3, 7}, distinctLeaves([]int16{7, 3, 3, 0, 7}))
}
