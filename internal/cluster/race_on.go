//go:build race

package cluster

// Tests under the race detector run race-checked servers too.
var buildFlags = []string{"-race"}
