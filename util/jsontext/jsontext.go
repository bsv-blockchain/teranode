// Package jsontext encodes strings for JSON documents that are built by hand.
package jsontext

import (
	"encoding/json"
	"strings"
)

// Quote returns s as a quoted JSON string. It leaves <, > and & as they are, so "<nil>" reads
// as written.
func Quote(s string) string {
	var b strings.Builder

	encoder := json.NewEncoder(&b)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(s) // encoding a string into a strings.Builder cannot fail

	return strings.TrimSuffix(b.String(), "\n")
}
