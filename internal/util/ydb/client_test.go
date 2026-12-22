package client

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"go.uber.org/zap"
)

func TestCheckConnectivity(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	dsn := "grpc://" + listener.Addr().String() + "/test"
	db, err := NewYdbClient(t.Context(), zap.NewNop(), dsn, time.Second, ydb.WithBalancer(balancers.SingleConn()))
	require.NoError(t, err)
	defer db.GetDriver().Close(t.Context())

	checkFailure := func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		require.Error(t, db.CheckConnectivity(ctx))
	}
	t.Run("no response", checkFailure)
	require.NoError(t, listener.Close())
	t.Run("connection refused", checkFailure)
}
