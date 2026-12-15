package expiringmap

import (
	"sort"
	"sync"
	"time"
)

type itemWrapper[V any] struct {
	item    V
	expiry  int64
	addedAt int64
	weight  int64
	seq     uint64 // insertion sequence, unique where clock readings can repeat
}

// ExpiringMap is a map that expires items after a given duration.
// It uses go generics to allow for any type of key and value, although
// the key must be comparable.
// The map is safe for concurrent use.
type ExpiringMap[K comparable, V any] struct {
	mu         sync.RWMutex
	expiry     time.Duration
	items      map[K]*itemWrapper[V]
	evictionCh chan []V
	evictionFn func(K, V) bool
	stopCh     chan struct{}
	maxSize    int

	// randomEviction selects the cap-eviction policy: false evicts the oldest
	// entry by insertion time, which scans every entry; true evicts whichever
	// entry a map iteration yields first, one step whatever the size.
	randomEviction bool

	// maxWeight bounds weight, the summed weigh of every entry; 0 means no bound.
	maxWeight int64
	weigh     func(V) int64
	weight    int64

	// order lists entries by insertion under a weight bound, so the oldest-first
	// policy evicts without scanning the map. An element whose key is gone or was
	// set again since is stale and skipped; order[orderHead:] is still to visit.
	order     []orderedKey[K]
	orderHead int
	seq       uint64
}

type orderedKey[K comparable] struct {
	key K
	seq uint64
}

// New creates a new ExpiringMap with the given expiry duration.
func New[K comparable, V any](expire time.Duration) *ExpiringMap[K, V] {
	m := &ExpiringMap[K, V]{
		expiry: expire,
		items:  make(map[K]*itemWrapper[V]),
		stopCh: make(chan struct{}),
	}

	if expire != 0 {
		ticker := time.NewTicker(expire)
		go func() {
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					m.clean()
				case <-m.stopCh:
					return
				}
			}
		}()
	}

	return m
}

// Stop stops the background cleanup goroutine.
func (m *ExpiringMap[K, V]) Stop() {
	select {
	case <-m.stopCh:
		// already stopped
	default:
		close(m.stopCh)
	}
}

func (m *ExpiringMap[K, V]) WithEvictionChannel(ch chan []V) *ExpiringMap[K, V] {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.evictionCh = ch
	return m
}

func (m *ExpiringMap[K, V]) WithEvictionFunction(f func(K, V) bool) *ExpiringMap[K, V] {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.evictionFn = f
	return m
}

// WithMaxSize bounds the map to at most n entries. Inserting a new key when
// the map is at capacity evicts the oldest entry (by insertion time) before
// the new entry is added. If an eviction function is configured and it vetoes
// the eviction of the oldest entry, the new entry is dropped instead — the
// cap is always honored. A value of 0 (the default) disables the cap and
// preserves the original unbounded behaviour. WithRandomEviction swaps the
// oldest-entry policy for an arbitrary-entry one.
//
// Note: the eviction-channel send is non-blocking on both the cap-eviction
// path (inside Set) and the TTL clean() path (the ticker) — the notification
// is dropped if the channel is full — so eviction never blocks under m.mu.
func (m *ExpiringMap[K, V]) WithMaxSize(n int) *ExpiringMap[K, V] {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.maxSize = n
	return m
}

// WithMaxWeight bounds the summed weight of the entries to max, weigh giving
// an entry's weight once, when it is set: the bytes it holds, for example.
// Setting an entry that does not fit evicts entries under the configured
// policy until it does. An entry heavier than max on its own is not kept, and
// replaces nothing: any earlier value for its key is removed. If an eviction
// function vetoes an eviction, the new entry is dropped, as for WithMaxSize. A
// max of 0 disables the bound. It applies alongside WithMaxSize. Entries
// already in the map are weighed with weigh and evicted under the configured
// policy until they fit, unless the eviction function vetoes one, which
// leaves them above the bound.
func (m *ExpiringMap[K, V]) WithMaxWeight(maxWeight int64, weigh func(V) int64) *ExpiringMap[K, V] {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.maxWeight = maxWeight
	m.weigh = weigh
	m.weight = 0

	for _, item := range m.items {
		item.weight = 0
		if weigh != nil {
			item.weight = weigh(item.item)
		}

		m.weight += item.weight
	}

	m.order, m.orderHead = m.order[:0], 0

	if maxWeight > 0 {
		for key, item := range m.items {
			m.order = append(m.order, orderedKey[K]{key: key, seq: item.seq})
		}

		sort.Slice(m.order, func(i, j int) bool { return m.order[i].seq < m.order[j].seq })

		if m.weight > maxWeight {
			_ = m.evictUntilLocked(maxWeight)
		}
	}

	return m
}

// Weight returns the summed weight of the entries, expired ones the sweeper
// has not removed included. It is 0 without WithMaxWeight.
func (m *ExpiringMap[K, V]) Weight() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.weight
}

// WithRandomEviction makes a cap eviction remove whichever entry a map
// iteration yields first instead of the oldest. Finding the oldest entry
// scans the whole map on every insert at the cap, which is linear in the cap;
// a map with hundreds of thousands of entries, such as the legacy service's
// set of transaction hashes already asked for, needs this one-step policy.
// The eviction function and channel fire for the removed entry exactly as
// they do for the oldest-entry policy.
func (m *ExpiringMap[K, V]) WithRandomEviction() *ExpiringMap[K, V] {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.randomEviction = true
	return m
}

// Set sets the value for the given key.
func (m *ExpiringMap[K, V]) Set(key K, value V) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()

	weight, fits := m.makeRoomLocked(key, value)
	if !fits {
		return
	}

	m.items[key] = &itemWrapper[V]{
		item:    value,
		expiry:  now.Add(m.expiry).UnixNano(),
		addedAt: now.UnixNano(),
		weight:  weight,
		seq:     m.seq,
	}
	m.weight += weight
	m.recordOrderLocked(key, m.seq)
	m.seq++
}

// makeRoomLocked evicts what the size and weight caps need before key is set
// to value, removes an existing entry for key once there is room, and returns
// value's weight. It returns false when value cannot be kept: it is heavier
// than the weight cap, which drops an existing entry for key too, or the
// eviction function vetoed an eviction. A veto leaves an existing entry for
// key in place, unless an earlier eviction in the same attempt took it, which
// the eviction function allowed and was told of. The caller must hold m.mu for
// writing.
func (m *ExpiringMap[K, V]) makeRoomLocked(key K, value V) (int64, bool) {
	var weight int64
	if m.weigh != nil {
		weight = m.weigh(value)
	}

	if m.maxWeight > 0 && weight > m.maxWeight {
		if _, exists := m.items[key]; exists {
			m.deleteLocked(key)
		}

		return 0, false
	}

	if _, exists := m.items[key]; !exists && m.maxSize > 0 && len(m.items) >= m.maxSize {
		if !m.evictOneLocked() {
			return 0, false
		}
	}

	// The entry value replaces does not count against its room, and may itself be evicted.
	for m.maxWeight > 0 && m.weight-m.weightOfLocked(key)+weight > m.maxWeight {
		if !m.evictStepLocked() {
			return 0, false
		}
	}

	if _, exists := m.items[key]; exists {
		m.deleteLocked(key)
	}

	return weight, true
}

// weightOfLocked returns the weight of key's entry, or 0 when there is none.
// The caller must hold m.mu.
func (m *ExpiringMap[K, V]) weightOfLocked(key K) int64 {
	if item, ok := m.items[key]; ok {
		return item.weight
	}

	return 0
}

// evictUntilLocked evicts entries under the configured policy until the summed
// weight is at most target. It returns false when the eviction function vetoes
// an eviction or nothing is left to evict. The caller must hold m.mu for
// writing.
func (m *ExpiringMap[K, V]) evictUntilLocked(target int64) bool {
	for m.weight > target {
		if !m.evictStepLocked() {
			return false
		}
	}

	return true
}

// evictStepLocked evicts one entry under the configured policy. The
// oldest-first policy takes it from the front of order instead of scanning the
// map. Elements left stale by deletes, expiry or a key set again are skipped on
// the way, each once, since the front only moves forward. It returns false
// when the eviction function vetoes the eviction or nothing is left to evict.
// The caller must hold m.mu for writing.
func (m *ExpiringMap[K, V]) evictStepLocked() bool {
	if m.randomEviction {
		return m.evictOneLocked()
	}

	for m.orderHead < len(m.order) {
		entry := m.order[m.orderHead]

		item, ok := m.items[entry.key]
		if !ok || item.seq != entry.seq {
			m.orderHead++
			continue
		}

		if m.evictionFn != nil && !m.evictionFn(entry.key, item.item) {
			return false
		}

		m.orderHead++
		m.deleteLocked(entry.key)

		if m.evictionCh != nil {
			select {
			case m.evictionCh <- []V{item.item}:
			default:
			}
		}

		return true
	}

	return false
}

// recordOrderLocked appends key to order under a weight bound, and drops the
// stale and visited elements once they outnumber the live entries. Deletes and
// expiry leave their elements behind until the next insertion, which brings
// order back within about twice the map. The caller must hold m.mu for writing.
func (m *ExpiringMap[K, V]) recordOrderLocked(key K, seq uint64) {
	if m.maxWeight <= 0 {
		return
	}

	m.order = append(m.order, orderedKey[K]{key: key, seq: seq})

	if len(m.order) <= 2*len(m.items)+64 {
		return
	}

	live := m.order[:0]

	for _, entry := range m.order[m.orderHead:] {
		if item, ok := m.items[entry.key]; ok && item.seq == entry.seq {
			live = append(live, entry)
		}
	}

	clear(m.order[len(live):])
	m.order, m.orderHead = live, 0
}

// deleteLocked removes key and its weight. The caller must hold m.mu for writing.
func (m *ExpiringMap[K, V]) deleteLocked(key K) {
	if item, ok := m.items[key]; ok {
		m.weight -= item.weight
		delete(m.items, key)
	}
}

// SetIfAbsent sets the value for the given key only if the key is absent, and
// returns whether it wrote. An entry past its expiry that the sweeper has not
// yet removed counts as absent, as it does for Get. It takes the lock once, so
// two callers racing on one key see exactly one true. The size cap applies as
// in Set, and a vetoed eviction returns false without writing.
func (m *ExpiringMap[K, V]) SetIfAbsent(key K, value V) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()

	if item, exists := m.items[key]; exists && now.UnixNano() <= item.expiry {
		return false
	}

	weight, fits := m.makeRoomLocked(key, value)
	if !fits {
		return false
	}

	m.items[key] = &itemWrapper[V]{
		item:    value,
		expiry:  now.Add(m.expiry).UnixNano(),
		addedAt: now.UnixNano(),
		weight:  weight,
		seq:     m.seq,
	}
	m.weight += weight
	m.recordOrderLocked(key, m.seq)
	m.seq++

	return true
}

// evictOneLocked removes one entry under the configured policy: the oldest by
// default, or an arbitrary one after WithRandomEviction. The caller must hold
// m.mu for writing. Returns true if an entry was evicted; false if there was
// nothing to evict or the eviction function vetoed it.
func (m *ExpiringMap[K, V]) evictOneLocked() bool {
	if !m.randomEviction {
		return m.evictOldestLocked()
	}

	for key, item := range m.items {
		if m.evictionFn != nil && !m.evictionFn(key, item.item) {
			return false
		}

		m.deleteLocked(key)

		if m.evictionCh != nil {
			select {
			case m.evictionCh <- []V{item.item}:
			default:
			}
		}

		return true
	}

	return false
}

// evictOldestLocked removes the entry with the smallest addedAt timestamp.
// The caller must hold m.mu for writing. The configured eviction function
// and channel (if any) fire for the removed entry, mirroring TTL eviction.
// Returns true if an entry was evicted; false if the eviction function vetoed
// the removal (in which case the caller must not insert a new entry, to
// preserve the cap).
func (m *ExpiringMap[K, V]) evictOldestLocked() bool {
	var (
		oldestKey  K
		oldestItem *itemWrapper[V]
		haveOldest bool
	)

	for key, item := range m.items {
		if !haveOldest || item.addedAt < oldestItem.addedAt {
			oldestKey = key
			oldestItem = item
			haveOldest = true
		}
	}

	if !haveOldest {
		return false
	}

	if m.evictionFn != nil && !m.evictionFn(oldestKey, oldestItem.item) {
		return false
	}

	m.deleteLocked(oldestKey)

	if m.evictionCh != nil {
		select {
		case m.evictionCh <- []V{oldestItem.item}:
		default:
		}
	}

	return true
}

// Expiry reports when key stops being returned by Get, and false when key is absent
// or has already expired.
func (m *ExpiringMap[K, V]) Expiry(key K) (time.Time, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	item, ok := m.items[key]
	if !ok || time.Now().UnixNano() > item.expiry {
		return time.Time{}, false
	}

	return time.Unix(0, item.expiry), true
}

// Get returns the value for the given key.
func (m *ExpiringMap[K, V]) Get(key K) (value V, ok bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	item, ok := m.items[key]
	if !ok {
		return
	}

	if time.Now().UnixNano() > item.expiry {
		ok = false
		return
	}

	value = item.item
	return
}

// GetAndDelete removes the entry for key and returns its value, in one step
// under the write lock. ok reports whether this call removed an entry, so when
// several goroutines race for the same key exactly one of them gets ok == true.
//
// Expiry is ignored: an entry the cleaner has not yet removed is still returned.
// The eviction function and channel do not fire, as with Delete. A caller that
// hands ownership of a value through the map can rely on both: the goroutine
// that gets ok == true is the only one that will ever see the value leave it.
func (m *ExpiringMap[K, V]) GetAndDelete(key K) (value V, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	item, ok := m.items[key]
	if !ok {
		return
	}

	m.deleteLocked(key)

	return item.item, true
}

// Delete deletes the given key from the map.
func (m *ExpiringMap[K, V]) Delete(key K) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.deleteLocked(key)
}

// Len returns the number of items in the map.
func (m *ExpiringMap[K, V]) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.items)
}

// IterateWithFn iterates over the map and calls the given function for each item.
// If the function returns false, the iteration stops.
func (m *ExpiringMap[K, V]) IterateWithFn(fn func(K, V) bool, stopCh ...chan bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ch := make(chan bool)
	if len(stopCh) > 0 {
		ch = stopCh[0]
	}

	for key, item := range m.items {
		select {
		case <-ch:
			return
		default:
			if !fn(key, item.item) {
				return
			}
		}
	}
}

// Items returns a copy of the items in the map.
func (m *ExpiringMap[K, V]) Items() map[K]V {
	m.mu.RLock()
	defer m.mu.RUnlock()

	items := make(map[K]V, len(m.items))

	for key, item := range m.items {
		items[key] = item.item
	}

	return items
}

// Clear clears the map.
func (m *ExpiringMap[K, V]) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.items = make(map[K]*itemWrapper[V])
	m.weight = 0
	m.order, m.orderHead = nil, 0
}

func (m *ExpiringMap[K, V]) clean() {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UnixNano()

	var expiredItems []V

	for key, item := range m.items {
		if now > item.expiry {
			if m.evictionFn != nil && !m.evictionFn(key, item.item) {
				continue
			}

			if m.evictionCh != nil {
				expiredItems = append(expiredItems, item.item)
			}

			m.deleteLocked(key)
		}
	}

	if m.evictionCh != nil && len(expiredItems) > 0 {
		// Non-blocking send: clean() holds m.mu, so a blocking send to a full
		// (or unconsumed) eviction channel would stall the ticker under the
		// write lock and deadlock all Get/Set/Delete/Len. Drop the notification
		// if the consumer can't keep up, matching the cap-eviction path.
		select {
		case m.evictionCh <- expiredItems:
		default:
		}
	}
}
