package appserver

import "testing"

func reportCleanupError(t *testing.T, label string, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("%s: %v", label, err)
	}
}
