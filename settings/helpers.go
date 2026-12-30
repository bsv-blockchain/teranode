package settings

import (
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/ordishs/gocore"
)

func getString(key, defaultValue string, alternativeContext ...string) string {
	value, _ := gocore.Config(alternativeContext...).Get(key, defaultValue)

	return value
}

func getMultiString(key, sep string, defaultValues []string, alternativeContext ...string) []string {
	value, _ := gocore.Config(alternativeContext...).GetMulti(key, sep, defaultValues)

	return value
}

func getMultiStringMap(key, sep string, defaultValues []string, alternativeContext ...string) map[string]struct{} {
	slice := getMultiString(key, sep, defaultValues, alternativeContext...)

	m := make(map[string]struct{}, len(slice))
	for _, value := range slice {
		m[value] = struct{}{}
	}

	return m
}

func getInt(key string, defaultValue int, alternativeContext ...string) int {
	value, _ := gocore.Config(alternativeContext...).GetInt(key, defaultValue)

	return value
}

func getInt32(key string, defaultValue int32, alternativeContext ...string) int32 {
	value, _ := gocore.Config(alternativeContext...).GetInt32(key, defaultValue)

	return value
}

func getInt64(key string, defaultValue int64, alternativeContext ...string) int64 {
	value, _ := gocore.Config(alternativeContext...).GetInt64(key, defaultValue)

	return value
}

func getUint32(key string, defaultValue uint32, alternativeContext ...string) uint32 {
	value, _ := gocore.Config(alternativeContext...).GetUint32(key, defaultValue)

	return value
}

func getUint64(key string, defaultValue uint64, alternativeContext ...string) uint64 {
	value, _ := gocore.Config(alternativeContext...).GetUint64(key, defaultValue)

	return value
}

// getUint64AtLeast reads a uint64 setting and raises it to floor when the configured value is
// lower. For settings where too small a value is unsafe rather than merely slow, so that a
// misconfiguration degrades into the safe minimum instead of taking effect. The override is
// reported on stderr rather than applied silently: an operator who set the value needs to know
// it did not take, or they lose an hour to it during an incident.
func getUint64AtLeast(key string, defaultValue, floor uint64, alternativeContext ...string) uint64 {
	value := getUint64(key, defaultValue, alternativeContext...)
	if value >= floor {
		return value
	}

	fmt.Fprintf(os.Stderr, "WARN: setting %s is %d, below the safe minimum %d — using %d\n", key, value, floor, floor)

	return floor
}

// getIntFloorUnlessZero reads an int setting and raises it to floor when it is configured
// to a positive value below the floor. Zero is left alone: for settings where it means
// "uncapped" rather than "unset", flooring it would silently turn an operator's intent to
// disable the cap into the floor value instead. The override is reported on stderr rather
// than applied silently, naming both this key and relatedKey, the setting that defines why
// the floor exists.
func getIntFloorUnlessZero(key string, defaultValue, floor int, relatedKey string, alternativeContext ...string) int {
	value := getInt(key, defaultValue, alternativeContext...)
	if value <= 0 || value >= floor {
		return value
	}

	fmt.Fprintf(os.Stderr, "WARN: setting %s is %d, below the floor of %d set by %s — using %d\n", key, value, floor, relatedKey, floor)

	return floor
}

func getURL(key string, defaultValue string, alternativeContext ...string) *url.URL {
	str, _ := gocore.Config(alternativeContext...).Get(key, defaultValue)
	if str == "" {
		return nil
	}

	u, err := urlutil.ParseMultiHostURL(str)
	if err != nil {
		return nil
	}

	return u
}

func getBool(key string, defaultValue bool, alternativeContext ...string) bool {
	return gocore.Config(alternativeContext...).GetBool(key, defaultValue)
}

// boolPtr returns a pointer to a concrete bool value. Used for settings
// fields that are typed *bool to distinguish "unset" (nil) from an explicit
// value, when the caller already has a definite value to assign (e.g. the
// global settings block, which is always fully populated).
func boolPtr(b bool) *bool {
	return &b
}

// getBoolPtr reads a bool setting and returns nil if the key is not
// explicitly configured (via env or config file), distinguishing "absent"
// from "explicitly false". Unlike getBool, no default value is applied here:
// callers that need tri-state semantics (unset / explicit-true /
// explicit-false) use the nil case as their own "inherit" signal.
func getBoolPtr(key string, alternativeContext ...string) *bool {
	str, ok := gocore.Config(alternativeContext...).Get(key)
	if !ok {
		return nil
	}

	b, err := strconv.ParseBool(str)
	if err != nil {
		return nil
	}

	return &b
}

// warnOutput is where getBoolRenamed reports a deprecated key; tests replace it to read the warning.
var warnOutput io.Writer = os.Stderr

// getBoolRenamed reads a bool setting whose key was renamed from oldKey. key wins when it is set;
// otherwise oldKey is read, so a configuration written before the rename keeps working. A key counts
// as set when it has a non-empty value, and its value is read as getBool reads it, so an invalid value
// means false, as it did before the rename. Setting oldKey prints a warning naming key, whether or not
// key is also set.
func getBoolRenamed(key, oldKey string, defaultValue bool, alternativeContext ...string) bool {
	oldSet := keyIsSet(oldKey, alternativeContext...)
	if oldSet {
		fmt.Fprintf(warnOutput, "WARN: setting %s is deprecated and is read only when %s is not set; rename it to %s\n", oldKey, key, key)
	}

	if keyIsSet(key, alternativeContext...) {
		return getBool(key, defaultValue, alternativeContext...)
	}

	if oldSet {
		return getBool(oldKey, defaultValue, alternativeContext...)
	}

	return defaultValue
}

// warnRemovedKey prints a warning when a configuration still sets key, a setting that no longer
// exists, saying what decides its behaviour now.
func warnRemovedKey(key, replacedBy string, alternativeContext ...string) {
	if keyIsSet(key, alternativeContext...) {
		fmt.Fprintf(warnOutput, "WARN: setting %s was removed and is ignored; %s\n", key, replacedBy)
	}
}

// keyIsSet reports whether key has a non-empty value, the test getBool uses before it falls back to
// its default.
func keyIsSet(key string, alternativeContext ...string) bool {
	str, ok := gocore.Config(alternativeContext...).Get(key)

	return ok && str != ""
}

func getFloat64(key string, defaultValue float64, alternativeContext ...string) float64 {
	value, _ := gocore.Config(alternativeContext...).GetFloat64(key, defaultValue)

	return value
}

func getDuration(key string, defaultValue time.Duration, alternativeContext ...string) time.Duration {
	d, err, _ := gocore.Config(alternativeContext...).GetDuration(key, defaultValue)
	if err != nil {
		panic(err)
	}

	return d
}

func getPort(key string, defaultValue int, alternativeContext ...string) int {
	portPrefix := getString("PORT_PREFIX", "", alternativeContext...)
	port := getString(key, strconv.Itoa(defaultValue), alternativeContext...)

	portInt, err := strconv.Atoi(portPrefix + port)
	if err != nil {
		panic(err)
	}

	return portInt
}

func getIntSlice(key string, defaultValue []int, alternativeContext ...string) []int {
	// Get the string values
	strValues := getMultiString(key, ",", []string{}, alternativeContext...)

	// If no values found, return default
	if len(strValues) == 0 {
		return defaultValue
	}

	// Convert strings to ints
	result := make([]int, 0, len(strValues))

	for _, str := range strValues {
		val, err := strconv.Atoi(str)
		if err == nil {
			result = append(result, val)
		}
	}

	// If conversion failed for all values, return default
	if len(result) == 0 {
		return defaultValue
	}

	return result
}

// getPostgresPoolSettings reads service-specific PostgreSQL pool settings.
// Returns nil if no service-specific settings are configured (will use global defaults).
// Only returns a PostgresSettings pointer if at least one setting is explicitly configured.
func getPostgresPoolSettings(servicePrefix string, alternativeContext ...string) *PostgresSettings {
	maxOpenConns := getInt(servicePrefix+"_postgres_maxOpenConns", 0, alternativeContext...)
	maxIdleConns := getInt(servicePrefix+"_postgres_maxIdleConns", 0, alternativeContext...)
	connMaxLifetime := getDuration(servicePrefix+"_postgres_connMaxLifetime", 0, alternativeContext...)
	connMaxIdleTime := getDuration(servicePrefix+"_postgres_connMaxIdleTime", 0, alternativeContext...)
	retryMaxAttempts := getInt(servicePrefix+"_postgres_retryMaxAttempts", 0, alternativeContext...)
	retryBaseDelay := getDuration(servicePrefix+"_postgres_retryBaseDelay", 0, alternativeContext...)
	retryEnabled := getBool(servicePrefix+"_postgres_retryEnabled", false, alternativeContext...)
	// circuitBreakerEnabled is nil when the key is not explicitly configured, so
	// an absent key is distinguishable from an explicit "false" - the latter
	// must be able to opt a service out of a globally-enabled circuit breaker.
	circuitBreakerEnabled := getBoolPtr(servicePrefix+"_postgres_circuitBreakerEnabled", alternativeContext...)
	circuitBreakerFailureThreshold := getInt(servicePrefix+"_postgres_circuitBreakerFailureThreshold", 0, alternativeContext...)
	circuitBreakerHalfOpenMax := getInt(servicePrefix+"_postgres_circuitBreakerHalfOpenMax", 0, alternativeContext...)
	circuitBreakerCooldown := getDuration(servicePrefix+"_postgres_circuitBreakerCooldown", 0, alternativeContext...)
	circuitBreakerFailureWindow := getDuration(servicePrefix+"_postgres_circuitBreakerFailureWindow", 0, alternativeContext...)

	// Only return settings if at least one is configured (non-zero)
	if maxOpenConns == 0 && maxIdleConns == 0 && connMaxLifetime == 0 && connMaxIdleTime == 0 &&
		retryMaxAttempts == 0 && retryBaseDelay == 0 && !retryEnabled && circuitBreakerEnabled == nil &&
		circuitBreakerFailureThreshold == 0 && circuitBreakerHalfOpenMax == 0 &&
		circuitBreakerCooldown == 0 && circuitBreakerFailureWindow == 0 {
		return nil
	}

	return &PostgresSettings{
		MaxOpenConns:                   maxOpenConns,
		MaxIdleConns:                   maxIdleConns,
		ConnMaxLifetime:                connMaxLifetime,
		ConnMaxIdleTime:                connMaxIdleTime,
		RetryMaxAttempts:               retryMaxAttempts,
		RetryBaseDelay:                 retryBaseDelay,
		RetryEnabled:                   retryEnabled,
		CircuitBreakerEnabled:          circuitBreakerEnabled,
		CircuitBreakerFailureThreshold: circuitBreakerFailureThreshold,
		CircuitBreakerHalfOpenMax:      circuitBreakerHalfOpenMax,
		CircuitBreakerCooldown:         circuitBreakerCooldown,
		CircuitBreakerFailureWindow:    circuitBreakerFailureWindow,
	}
}

// warnDeprecatedKey is the one deprecation line settings emits, so every
// renamed key reads the same way in a startup log.
func warnDeprecatedKey(oldKey, newKey string) {
	fmt.Fprintf(os.Stderr, "WARN: setting %s is deprecated and will be removed with the legacy service — set %s instead\n", oldKey, newKey)
}

// getBoolWithFallback reads newKey; when it is unset it honours oldKey, the
// spelling the legacy service used, and says so. An explicit newKey wins.
// An empty value counts as unset, which is also what gocore leaves behind
// when a key is cleared with Set(key, "").
func getBoolWithFallback(newKey, oldKey string, defaultValue bool, alternativeContext ...string) bool {
	if v, ok := gocore.Config(alternativeContext...).Get(newKey); ok && v != "" {
		return getBool(newKey, defaultValue, alternativeContext...)
	}

	if v, ok := gocore.Config(alternativeContext...).Get(oldKey); ok && v != "" {
		warnDeprecatedKey(oldKey, newKey)

		return getBool(oldKey, defaultValue, alternativeContext...)
	}

	return defaultValue
}

// getIntWithFallback is getBoolWithFallback for an int key.
func getIntWithFallback(newKey, oldKey string, defaultValue int, alternativeContext ...string) int {
	if v, ok := gocore.Config(alternativeContext...).Get(newKey); ok && v != "" {
		return getInt(newKey, defaultValue, alternativeContext...)
	}

	if v, ok := gocore.Config(alternativeContext...).Get(oldKey); ok && v != "" {
		warnDeprecatedKey(oldKey, newKey)

		return getInt(oldKey, defaultValue, alternativeContext...)
	}

	return defaultValue
}

// getMultiStringWithFallback is getBoolWithFallback for a list key.
func getMultiStringWithFallback(newKey, oldKey, sep string, defaultValues []string, alternativeContext ...string) []string {
	if v, ok := gocore.Config(alternativeContext...).Get(newKey); ok && v != "" {
		return getMultiString(newKey, sep, defaultValues, alternativeContext...)
	}

	if v, ok := gocore.Config(alternativeContext...).Get(oldKey); ok && v != "" {
		warnDeprecatedKey(oldKey, newKey)

		return getMultiString(oldKey, sep, defaultValues, alternativeContext...)
	}

	return defaultValues
}

// getUint64WithFallback is getBoolWithFallback for a uint64 key.
func getUint64WithFallback(newKey, oldKey string, defaultValue uint64, alternativeContext ...string) uint64 {
	if v, ok := gocore.Config(alternativeContext...).Get(newKey); ok && v != "" {
		return getUint64(newKey, defaultValue, alternativeContext...)
	}

	if v, ok := gocore.Config(alternativeContext...).Get(oldKey); ok && v != "" {
		warnDeprecatedKey(oldKey, newKey)

		return getUint64(oldKey, defaultValue, alternativeContext...)
	}

	return defaultValue
}
