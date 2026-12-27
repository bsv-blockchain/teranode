package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// nodeSetting is one settings key written for a single node as key.docker.teranodeN.
type nodeSetting struct {
	Key   string
	Value string
}

// nodeProfiles are per-node settings bundles for -node-profile. They put one node on a code
// path the default settings never take, so a chaos run covers it while the other nodes keep the
// defaults and validate that node's blocks. Paths live under the node's own data directory.
var nodeProfiles = map[string][]nodeSetting{
	// ba-disk: block assembly on disk. The tx map on disk instead of in memory, subtrees mmapped,
	// the unmined reload sorted on disk with a tiny buffer so it spills, lane positions stamped
	// (shadow), and validator batches sent in the columnar format.
	"ba-disk": {
		{"blockassembly_txMapDirs", "${DATADIR}/ba-txmap"},
		{"blockassembly_subtreeMmapDir", "${DATADIR}/ba-mmap"},
		{"blockassembly_unminedTxDiskSortEnabled", "true"},
		{"blockassembly_onRestartValidateParentChain", "false"},
		{"blockassembly_unminedTxSortBufferRecords", "1000"},
		{"blockassembly_unminedTxDiskSortPath", "${DATADIR}/ba-sort"},
		{"utxostore_laneMigration", "shadow"},
		{"blockassembly_useColumnarBatch", "true"},
	},
	// ba-bounded: block assembly under pressure. A bounded ingest queue and held limit so load
	// sheds, a 1 MB block size cap so candidates are filtered, small subtrees so blocks carry many,
	// single-transaction sends, and a 5-block retention so a short reorg reaches the deep-reorg halt.
	"ba-bounded": {
		{"blockassembly_maxQueueItems", "2000"},
		{"blockassembly_maxTransactionsInMemory", "1000"}, // below a flood's backlog between blocks, so it sheds
		{"blockmaxsize", "1000000"},
		{"initial_merkle_items_per_subtree", "1024"},
		{"minimum_merkle_items_per_subtree", "1024"},
		{"maximum_merkle_items_per_subtree", "1024"},
		{"blockassembly_useDynamicSubtreeSize", "false"},
		{"blockassembly_sendBatchSize", "0"},
		{"global_blockHeightRetention", "5"},
		{"utxostore_unminedTxRetention", "2"},
		{"pruner_skipDuringCatchup", "true"}, // retention below 288 needs it (see aggressiveRetention)
	},
	// ba-newarch: main's re-architected block assembly, all of it off by default. A fork reorg is
	// applied to the pending set in place (fast path), the template stops at the first unstored
	// subtree, a fork reorg waits for its first 2 subtree stores for at most 30s, and the store
	// queue holds only 8 MB so its wait and drop paths are reached. Subtrees are a fixed 128
	// items, so wallet-rate load chains subtrees and keeps the store queue and the cut busy.
	"ba-newarch": {
		{"initial_merkle_items_per_subtree", "128"},
		{"minimum_merkle_items_per_subtree", "128"},
		{"maximum_merkle_items_per_subtree", "128"},
		{"blockassembly_useDynamicSubtreeSize", "false"},
		{"blockassembly_reorgFastPath", "true"},
		{"blockassembly_storedPrefixTemplate", "true"},
		{"blockassembly_reorgAwaitedSubtrees", "2"},
		{"blockassembly_reorgStoreDeadline", "30s"},
		{"blockassembly_storeQueueMaxMB", "8"},
	},
	// ba-lanes-cap: the lanes running cap. Lane positions stamped (shadow) with a 3-block unmined
	// retention, so transactions left unmined reach the cap within a few blocks, and small lane
	// grants so leases are renewed often. The cap locks and drops only once the node's history is
	// converted (teranode-cli convert-lane-history), which chaosctl does after the first start.
	"ba-lanes-cap": {
		{"utxostore_laneMigration", "shadow"},
		{"utxostore_unminedTxRetention", "3"},
		{"global_blockHeightRetention", "8"},
		{"pruner_skipDuringCatchup", "true"},
		{"blockchain_laneGrantMin", "10"},
		{"blockchain_laneGrantDuration", "5s"},      // grants sized to last 5s at the measured rate,
		{"blockchain_laneLeaseRenewInterval", "5s"}, // and renewed that often, so blocks 20s apart see new grants
	},
}

// parseNodeProfiles reads "2=ba-disk,3=ba-bounded" into node index -> profile settings. Profiles
// join with "+" ("2=ba-disk+ba-lanes-cap"): a key set by more than one takes the later value.
func parseNodeProfiles(spec string, n int) (map[int][]nodeSetting, error) {
	out := map[int][]nodeSetting{}
	if strings.TrimSpace(spec) == "" {
		return out, nil
	}
	for _, part := range strings.Split(spec, ",") {
		idxStr, name, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("-node-profile: %q is not N=profile", part)
		}
		idx, err := strconv.Atoi(idxStr)
		if err != nil || idx < 1 || idx > n {
			return nil, fmt.Errorf("-node-profile: node %q is not in 1..%d", idxStr, n)
		}
		if _, dup := out[idx]; dup {
			return nil, fmt.Errorf("-node-profile: node %d named twice", idx)
		}
		var settings []nodeSetting
		at := map[string]int{}
		for _, one := range strings.Split(name, "+") {
			bundle, ok := nodeProfiles[one]
			if !ok {
				return nil, fmt.Errorf("-node-profile: unknown profile %q (known: %s)", one, strings.Join(profileNames(), ", "))
			}
			for _, kv := range bundle {
				if i, seen := at[kv.Key]; seen {
					settings[i] = kv
					continue
				}
				at[kv.Key] = len(settings)
				settings = append(settings, kv)
			}
		}
		out[idx] = settings
	}
	return out, nil
}

func profileNames() []string {
	names := make([]string, 0, len(nodeProfiles))
	for k := range nodeProfiles {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}
