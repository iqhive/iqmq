//go:build !race

package sqs_test

// raceEnabled reports that this test binary has the race detector in it, which
// has the scheduler pick the next goroutine at random.
const raceEnabled = false
