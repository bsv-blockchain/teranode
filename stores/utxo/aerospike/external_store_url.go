package aerospike

import (
	"net/url"
	"strings"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
)

// parseExternalStoreURL parses the externalStore query parameter of the
// utxostore URL. That value is a blob store URL in its own right, and an HTTP
// blob store URL can carry a working password in its userinfo. url.Parse
// embeds its whole input in the error it returns, and even its bare reason can
// quote part of the password, so only a fixed reason is kept.
func parseExternalStoreURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, errors.NewConfigurationError("invalid externalStore URL in utxostore", urlutil.ParseErrorReason(err))
	}

	return u, nil
}

// externalPublishIsDurable reports whether a file written to the external store survives a crash
// once the write returns. Only the file store with fsyncMode data or none skips a sync.
func externalPublishIsDurable(u *url.URL) bool {
	if u == nil || u.Scheme != "file" {
		return true
	}

	mode := strings.ToLower(u.Query().Get("fsyncMode"))

	return mode != "data" && mode != "none"
}
