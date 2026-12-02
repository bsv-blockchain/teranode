// Copyright (c) 2013-2014 The btcsuite developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package addrmgr

import (
	"time"

	"github.com/bsv-blockchain/go-wire"
)

// KnownAddress tracks information about a known network address that is used
// to determine how viable an address is.
type KnownAddress struct {
	na          *wire.NetAddress
	srcAddr     *wire.NetAddress
	attempts    int
	lastattempt time.Time
	// lastCountAttempt is when a failure was last counted against this
	// address. Together with AddrManager.lastGood it bounds the damage one
	// outage can do: see AddrManager.Attempt.
	lastCountAttempt time.Time
	lastsuccess      time.Time
	tried            bool
	refs             int // reference count of new buckets
}

// NetAddress returns the underlying wire.NetAddress associated with the
// known address.
func (ka *KnownAddress) NetAddress() *wire.NetAddress {
	return ka.na
}

// Attempts returns how many failed attempts have been counted against the
// known address. It is the figure that demotes an address: chance divides
// selection weight by 1.5 per attempt, and isBad condemns an address with
// three failures and no success.
//
// Like every accessor on this type it takes no lock. That is safe on what
// GetAddress returns, which is a copy made under a.mtx that the manager never
// writes. Entries inside the manager are written under a.mtx and must only be
// read under it.
func (ka *KnownAddress) Attempts() int {
	return ka.attempts
}

// LastAttempt returns the last time the known address was attempted.
func (ka *KnownAddress) LastAttempt() time.Time {
	return ka.lastattempt
}

// snapshot returns a copy of the entry for a caller outside the manager, and
// must be called under a.mtx. The copy shares na and srcAddr, which is safe
// because the manager never changes a published wire.NetAddress in place: every
// update copies it, changes the copy and swaps the pointer.
func (ka *KnownAddress) snapshot() *KnownAddress {
	kaCopy := *ka

	return &kaCopy
}

// chance returns the selection probability for a known address.  The priority
// depends upon how recently the address has been seen, how recently it was last
// attempted and how often attempts to connect to it have failed.
func (ka *KnownAddress) chance() float64 {
	now := time.Now()
	lastAttempt := now.Sub(ka.lastattempt)

	if lastAttempt < 0 {
		lastAttempt = 0
	}

	c := 1.0

	// Very recent attempts are less likely to be retried.
	if lastAttempt < 10*time.Minute {
		c *= 0.01
	}

	// Failed attempts deprioritise.
	for i := ka.attempts; i > 0; i-- {
		c /= 1.5
	}

	return c
}

// isBad returns true if the address in question has not been tried in the last
// minute and meets one of the following criteria:
// 1) It claims to be from the future
// 2) It hasn't been seen in over a month
// 3) It has failed at least three times and never succeeded
// 4) It has failed ten times in the last week
// All addresses that meet these criteria are assumed to be worthless and not
// worth keeping hold of.
func (ka *KnownAddress) isBad() bool {
	if ka.lastattempt.After(time.Now().Add(-1 * time.Minute)) {
		return false
	}

	// From the future?
	if ka.na.Timestamp.After(time.Now().Add(10 * time.Minute)) {
		return true
	}

	// Over a month old?
	if ka.na.Timestamp.Before(time.Now().Add(-1 * numMissingDays * time.Hour * 24)) {
		return true
	}

	// Never succeeded?
	if ka.lastsuccess.IsZero() && ka.attempts >= numRetries {
		return true
	}

	// Hasn't succeeded in too long?
	if !ka.lastsuccess.After(time.Now().Add(-1*minBadDays*time.Hour*24)) &&
		ka.attempts >= maxFailures {
		return true
	}

	return false
}
