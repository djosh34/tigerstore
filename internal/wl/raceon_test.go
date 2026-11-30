//go:build race

package wl

// raceBuild reports whether the tests run under the race detector, which
// slows a cluster in one process past what its heaviest floods keep up
// with.
const raceBuild = true
