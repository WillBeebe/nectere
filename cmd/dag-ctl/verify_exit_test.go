package main

import "testing"

func TestSwarmVerifyPassed(t *testing.T) {
	cases := []struct {
		raw  string
		want bool
	}{
		{`{"swarm_id":"s","all_verified":true,"total_checked":3}`, true},
		{`{"swarm_id":"s","all_verified":false,"total_checked":3}`, false},
		{`{"swarm_id":"s"}`, false},
		{`not json`, false},
	}
	for _, tc := range cases {
		if got := swarmVerifyPassed([]byte(tc.raw)); got != tc.want {
			t.Fatalf("swarmVerifyPassed(%s) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}
