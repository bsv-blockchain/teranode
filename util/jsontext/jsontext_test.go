package jsontext

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQuote(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: `""`},
		{name: "nil error text", in: "<nil>", want: `"<nil>"`},
		{name: "quote and backslash", in: `say "hi" to C:\temp`, want: `"say \"hi\" to C:\\temp"`},
		{name: "trailing newline", in: "line\n", want: `"line\n"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, Quote(tc.in))
		})
	}
}
