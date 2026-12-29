package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProtectionRequiresMTLS(t *testing.T) {
	t.Parallel()

	require.ErrorContains(t, daemon(t.Context(), []string{"-encrypt-multicast"}), "requires mTLS")
	require.ErrorContains(t, receive(t.Context(), []string{"-require-encryption", "-job", "https://example.test", "-id", "alice"}), "requires mTLS")
}
