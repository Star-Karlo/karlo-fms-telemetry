package main

import (
	"context"
	"strings"
	"testing"
)

// The bucket has no versioning, so the rewrite must refuse to write where it reads.
func TestRewriteRefusesToOverwriteItsSource(t *testing.T) {
	for _, dst := range []string{"telemetry", "telemetry/", "/telemetry"} {
		err := rewrite(context.Background(), []string{"-bucket", "b", "-from", "2026-12-01", "-to", "2026-12-01", "-dst", dst})
		if err == nil || !strings.Contains(err.Error(), "never overwritten") {
			t.Errorf("-dst %q: got %v, want a refusal", dst, err)
		}
	}
}
