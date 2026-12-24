package health

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/bsv-blockchain/teranode/util/jsontext"
)

// Check represents a health check with a name and a function that performs the check,
// returning HTTP status code, message, and optional error.
type Check struct {
	Name  string
	Check func(context.Context, bool) (int, string, error)
}

func CheckAll(ctx context.Context, checkLiveness bool, checks []Check) (int, string, error) {
	var (
		overallStatus = http.StatusOK
		messages      = make([]string, 0, len(checks))
	)

	for _, check := range checks {
		status, message, err := check.Check(ctx, checkLiveness)
		if err != nil || status != http.StatusOK {
			overallStatus = http.StatusServiceUnavailable
		}

		var msg string

		resource := jsontext.Quote(check.Name)
		errText := jsontext.Quote(fmt.Sprintf("%v", err))

		// A message is nested only when it starts and ends with a brace and is valid as the contents
		// of a JSON array, such as one or more comma-separated CheckAll reports.
		if len(message) > 0 && message[0] == '{' && message[len(message)-1] == '}' && json.Valid([]byte("["+message+"]")) {
			msg = fmt.Sprintf(`{"resource": %s, "status": "%d", "error": %s, "dependencies": [%s]}`, resource, status, errText, message)
		} else {
			msg = fmt.Sprintf(`{"resource": %s, "status": "%d", "error": %s, "message": %s}`, resource, status, errText, jsontext.Quote(message))
		}

		messages = append(messages, msg)
	}

	return overallStatus, fmt.Sprintf(`{"status":"%d", "dependencies":[%s]}`, overallStatus, strings.Join(messages, ",\n")), nil
}
