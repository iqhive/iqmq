package jetstream_test

import (
	"testing"

	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// rootModuleBefore is [nq.RootModuleBeforeForTest].
func rootModuleBefore(t testing.TB, want string) (string, bool) {
	t.Helper()
	return nq.RootModuleBeforeForTest(t, want)
}
