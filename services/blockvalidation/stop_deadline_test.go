//go:build bvgaps

package blockvalidation

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/stretchr/testify/require"
)

// hungCloseConsumer is a Kafka block consumer whose Close does not return until released, as
// against a broker that has stopped answering.
type hungCloseConsumer struct {
	kafka.KafkaConsumerGroupI
	release chan struct{}
}

func (c *hungCloseConsumer) Close() error {
	<-c.release
	return nil
}

// GAP-BV-042 and GAP-BV-067 (BV-STARTUP-005): Stop returns nil within its deadline whatever the
// Kafka block consumer does. Today a hung Close holds Stop past the deadline, and with no
// consumer, the state BV-STARTUP-003's failure leaves, Stop panics.
func TestKnownDefect_StopReturnsWithinItsDeadlineWhateverTheKafkaConsumer(t *testing.T) {
	const deadline = 200 * time.Millisecond

	tests := []struct {
		name     string
		consumer func(release chan struct{}) kafka.KafkaConsumerGroupI
	}{
		{name: "close hangs", consumer: func(release chan struct{}) kafka.KafkaConsumerGroupI {
			return &hungCloseConsumer{release: release}
		}},
		{name: "no consumer", consumer: func(chan struct{}) kafka.KafkaConsumerGroupI { return nil }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stack := testhelpers.NewStack(t)
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })

			server := New(stack.Logger, stack.Settings, stack.SubtreeStore, stack.TxStore, stack.UTXOStore, nil, stack.Blockchain, tt.consumer(release), nil, nil)

			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			defer cancel()

			type result struct {
				err      error
				panicked any
			}

			done := make(chan result, 1)

			go func() {
				var r result

				defer func() {
					r.panicked = recover()
					done <- r
				}()

				r.err = server.Stop(ctx)
			}()

			select {
			case r := <-done:
				require.Nil(t, r.panicked, "Stop panicked")
				require.NoError(t, r.err)
			case <-time.After(deadline + time.Second):
				t.Fatalf("Stop still running %s after its %s deadline", time.Second, deadline)
			}
		})
	}
}
