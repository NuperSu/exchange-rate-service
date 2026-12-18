package postgres

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInvalidDatabaseURLDoesNotEchoCredentials(t *testing.T) {
	pool, err := NewPool(t.Context(), "host=localhost password='test-private-value", 1, 0)
	require.Nil(t, pool)
	require.ErrorContains(t, err, "invalid DATABASE_URL")
	require.NotContains(t, err.Error(), "test-private-value")
}
