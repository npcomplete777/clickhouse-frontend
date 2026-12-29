// Package livetest gates tests that need real ClickHouse / Postgres.
//
// Without infrastructure (plain `go test` in CI) these tests skip. With GRANULE_REQUIRE_LIVE=1
// (set by scripts/verify_all.sh) a missing dependency is a hard failure, so the verification
// run can never go green by quietly skipping the data-plane tests.
package livetest

import (
	"os"
	"testing"
)

// Required reports whether live infrastructure is mandatory for this test run.
func Required() bool {
	return os.Getenv("GRANULE_REQUIRE_LIVE") == "1"
}

// Unavailable skips (or fails, when GRANULE_REQUIRE_LIVE=1) because a live dependency is unreachable.
func Unavailable(t testing.TB, what string, err error) {
	t.Helper()
	if Required() {
		t.Fatalf("GRANULE_REQUIRE_LIVE=1 but %s is unavailable: %v", what, err)
	}
	t.Skipf("skipping: %s unavailable: %v", what, err)
}
