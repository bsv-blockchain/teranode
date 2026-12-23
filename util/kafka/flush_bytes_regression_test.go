package kafka

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/kafka/kafkatest"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// publishAndExpectDelivery publishes a message and waits for the consumer to receive it.
// Returns an error description if the message was not delivered.
func publishAndExpectDelivery(t *testing.T, ctx context.Context, logger ulogger.Logger, brokerAddr, topic, rawQuery string, payloadSize int) error {
	t.Helper()

	kafkaURL := &url.URL{
		Scheme:   "kafka",
		Host:     brokerAddr,
		Path:     topic,
		RawQuery: rawQuery,
	}

	producer, err := NewKafkaAsyncProducerFromURL(ctx, logger, kafkaURL, nil)
	if err != nil {
		return errors.NewProcessingError("failed to create producer", err)
	}
	producer.Start(ctx, make(chan *Message, 100))
	defer producer.Stop() //nolint:errcheck

	consumer, err := NewKafkaConsumerGroupFromURL(logger, kafkaURL, "consumer-"+topic, true, nil)
	if err != nil {
		return errors.NewProcessingError("failed to create consumer", err)
	}

	var received sync.WaitGroup
	received.Add(1)
	var receivedSize int

	consumer.Start(ctx, func(msg *KafkaMessage) error {
		receivedSize = len(msg.Value)
		received.Done()
		return nil
	})

	payload := make([]byte, payloadSize)
	_, _ = rand.Read(payload)

	producer.Publish(&Message{
		Key:   []byte("test-key"),
		Value: payload,
	})

	done := make(chan struct{})
	go func() {
		received.Wait()
		close(done)
	}()

	select {
	case <-done:
		if receivedSize != payloadSize {
			return errors.NewProcessingError("size mismatch: sent %d, received %d", payloadSize, receivedSize)
		}
		return nil
	case <-time.After(10 * time.Second):
		return errors.NewProcessingError("message not delivered within 10s (likely MESSAGE_TOO_LARGE)")
	}
}

// TestFlushBytesRegression_MessageTooLarge proves that the franz-go migration breaks
// message delivery for topics configured with small flush_bytes values (e.g. 64).
//
// The Sarama library treated flush_bytes as a flush threshold ("flush after N bytes").
// The franz-go migration reinterprets it as ProducerBatchMaxBytes (a hard batch size
// limit). With flush_bytes=64, this gets clamped to 512 bytes, causing Redpanda to
// reject messages larger than ~1KB with MESSAGE_TOO_LARGE.
//
// This reproduces the production incident on teranode-mainnet-eu-1 (2026-04-02)
// where a blocks-final Kafka message was rejected, causing block 942978 to never
// propagate to SVNodes.
func TestFlushBytesRegression_MessageTooLarge(t *testing.T) {
	t.Parallel() // its own topics and consumer groups on the shared broker

	logger := ulogger.TestLogger{}
	brokerAddr := kafkatest.SharedEnv(t).BrokerAddr

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Message sizes that mirror production payloads:
	// - 100 B:   small INV message
	// - 1 KB:    typical blocks-final (header + coinbase + subtree hashes)
	// - 10 KB:   blocks-final with large coinbase
	// - 100 KB:  large txmeta batch
	// - 500 KB:  upper bound blocks-final
	messageSizes := []int{100, 1_024, 10_240, 102_400, 512_000}

	for _, size := range messageSizes {
		t.Run(fmt.Sprintf("flush_bytes_64_%d_bytes", size), func(t *testing.T) {
			topic := kafkatest.UniqueName(fmt.Sprintf("regr-flush64-%d", size))

			// Production-equivalent config: flush_bytes=64
			// This is the exact setting from kafka_blocksFinalConfig on mainnet
			query := "partitions=1&replication=1&retention=60000&flush_bytes=64&flush_frequency=1s"

			err := publishAndExpectDelivery(t, ctx, logger, brokerAddr, topic, query, size)
			require.NoError(t, err, "%d-byte message with flush_bytes=64 should be delivered", size)
		})
	}
}

// TestFlushBytesRegression_DefaultBatchMax is the control test — same messages with
// default flush_bytes (1MB) should always be delivered.
func TestFlushBytesRegression_DefaultBatchMax(t *testing.T) {
	t.Parallel() // its own topics and consumer groups on the shared broker

	logger := ulogger.TestLogger{}
	brokerAddr := kafkatest.SharedEnv(t).BrokerAddr

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	messageSizes := []int{100, 1_024, 10_240, 102_400, 512_000}

	for _, size := range messageSizes {
		t.Run(fmt.Sprintf("default_%d_bytes", size), func(t *testing.T) {
			topic := kafkatest.UniqueName(fmt.Sprintf("regr-default-%d", size))

			// No flush_bytes — uses default (1MB)
			query := "partitions=1&replication=1&retention=60000&flush_frequency=1s"

			err := publishAndExpectDelivery(t, ctx, logger, brokerAddr, topic, query, size)
			require.NoError(t, err, "%d-byte message with default flush_bytes should be delivered", size)
		})
	}
}

// TestClampBatchMaxBytes_FloorShouldNotRestrictLargeMessages verifies that the
// clampBatchMaxBytes function does not set ProducerBatchMaxBytes to a value that
// would restrict normal message delivery.
func TestClampBatchMaxBytes_FloorShouldNotRestrictLargeMessages(t *testing.T) {
	tests := []struct {
		flushBytes int
		name       string
	}{
		{64, "production_blocks_final"},
		{1024, "production_legacy_inv"},
		{0, "zero"},
		{-1, "negative"},
		{1024 * 1024, "one_megabyte"},
	}

	for _, tt := range tests {
		t.Run(tt.name+"_flush_bytes_"+strconv.Itoa(tt.flushBytes), func(t *testing.T) {
			result := clampBatchMaxBytes(tt.flushBytes)

			// The clamped value must be at least 1MB to avoid MESSAGE_TOO_LARGE on
			// production payloads. The current implementation clamps to 512, which
			// is the root cause of the regression.
			require.GreaterOrEqual(t, result, int32(1024*1024),
				"ProducerBatchMaxBytes must be >= 1MB to avoid MESSAGE_TOO_LARGE on Redpanda; "+
					"flush_bytes=%d should not restrict batch size below 1MB", tt.flushBytes)
		})
	}
}

// waitForEndOffset polls until the broker holds want records across the topic's partitions.
// It reports false if that does not happen within the timeout, which also bounds each request.
func waitForEndOffset(ctx context.Context, admin *kadm.Client, topic string, want int64, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	for ; ctx.Err() == nil; time.Sleep(10 * time.Millisecond) {
		offsets, err := admin.ListEndOffsets(ctx, topic)
		if err != nil || offsets.Error() != nil {
			continue // a topic just created can report a partition error
		}

		var sum int64
		offsets.Each(func(offset kadm.ListedOffset) { sum += offset.Offset })

		if sum >= want {
			return true
		}
	}

	return false
}

// A lone message on these topics, as configured in settings.conf, reaches the broker in under 1s.
// Nothing follows it to push it out, so a long linger delays the block or subtree it announces.
func TestDefaultSettings_LoneMessageIsSentAtOnce(t *testing.T) {
	t.Parallel() // its own topics on the shared broker

	tSettings := settings.NewSettings()
	brokerAddr := kafkatest.SharedEnv(t).BrokerAddr

	tests := []struct {
		name string
		url  *url.URL
	}{
		{"blocks", tSettings.Kafka.BlocksConfig},
		{"blocks-final", tSettings.Kafka.BlocksFinalConfig},
		{"subtrees", tSettings.Kafka.SubtreesConfig},
		{"invalid-subtrees", tSettings.Kafka.InvalidSubtreesConfig},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.NotNil(t, tt.url)
			require.Contains(t, tt.url.RawQuery, "flush_bytes=64", "committed settings.conf was not loaded")
			t.Logf("RawQuery: %s", tt.url.RawQuery)

			// The test context resolves to the in-memory producer, which has no linger, so only
			// the query is taken from settings.
			topic := kafkatest.UniqueName("lone-" + tt.name)
			kafkaURL := *tt.url
			kafkaURL.Scheme = "kafka"
			kafkaURL.Host = brokerAddr
			kafkaURL.Path = "/" + topic

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			t.Cleanup(cancel)

			client, err := kgo.NewClient(kgo.SeedBrokers(brokerAddr))
			require.NoError(t, err)
			t.Cleanup(client.Close)
			admin := kadm.NewClient(client)

			producer, err := NewKafkaAsyncProducerFromURL(ctx, ulogger.TestLogger{}, &kafkaURL, &tSettings.Kafka)
			require.NoError(t, err)
			producer.Start(ctx, make(chan *Message, 100))
			t.Cleanup(func() { _ = producer.Stop() })
			require.Equal(t, 5*time.Millisecond, producer.Config.FlushFrequency)

			// The warm-up absorbs metadata loading. It must be acknowledged before the next
			// publish, or flush_messages=1 would make that one block.
			producer.Publish(&Message{Value: []byte("warm-up")})
			require.True(t, waitForEndOffset(ctx, admin, topic, 1, 20*time.Second), "warm-up message never reached the broker")
			require.Eventually(t, func() bool { return producer.client.BufferedProduceRecords() == 0 }, 5*time.Second, 10*time.Millisecond)

			start := time.Now()
			producer.Publish(&Message{Value: []byte("lone")})
			require.True(t, waitForEndOffset(ctx, admin, topic, 2, 20*time.Second), "lone message not at the broker after 20s")
			elapsed := time.Since(start)

			t.Logf("lone message reached the broker after %s", elapsed)
			require.Less(t, elapsed, time.Second, "lone message took %s to reach the broker", elapsed)
		})
	}
}
