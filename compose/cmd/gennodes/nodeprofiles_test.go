package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// -node-profile must name existing nodes and profiles, each node once, or generation stops.
func TestParseNodeProfiles(t *testing.T) {
	tests := []struct {
		spec    string
		want    map[int]int // node -> number of settings
		wantErr bool
	}{
		{spec: "", want: map[int]int{}},
		{spec: "2=ba-disk,3=ba-bounded", want: map[int]int{2: len(nodeProfiles["ba-disk"]), 3: len(nodeProfiles["ba-bounded"])}},
		{spec: " 1 = ba-disk ", wantErr: true}, // no spaces inside a pair
		{spec: "4=ba-disk", wantErr: true},
		{spec: "0=ba-disk", wantErr: true},
		{spec: "2=nope", wantErr: true},
		{spec: "2=ba-disk,2=ba-bounded", wantErr: true},
		{spec: "2", wantErr: true},
		// joined profiles: ba-disk and ba-lanes-cap both set utxostore_laneMigration, which is kept once
		{spec: "1=ba-newarch,2=ba-disk+ba-lanes-cap", want: map[int]int{1: len(nodeProfiles["ba-newarch"]), 2: len(nodeProfiles["ba-disk"]) + len(nodeProfiles["ba-lanes-cap"]) - 1}},
		{spec: "2=ba-disk+nope", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.spec, func(t *testing.T) {
			got, err := parseNodeProfiles(tc.spec, 3)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, got, len(tc.want))
			for idx, n := range tc.want {
				require.Len(t, got[idx], n)
			}
		})
	}
}
