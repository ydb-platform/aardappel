package reader

import (
	"aardappel/internal/types"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicreader"
)

type failingReader struct {
	readErr func() error
	closed  bool
}

func (r *failingReader) ReadMessage(context.Context) (*topicreader.Message, error) {
	return nil, r.readErr()
}

func (*failingReader) Commit(context.Context, *topicreader.Message) error {
	panic("unexpected commit")
}

func (r *failingReader) Close(context.Context) error {
	r.closed = true
	return nil
}

func TestReadTopicReadError(t *testing.T) {
	readErr := errors.New("unauthenticated")
	reader := &failingReader{readErr: func() error { return readErr }}
	errChannel := make(chan error, 1)

	ReadTopic(t.Context(), StreamInfo{}, reader, nil, nil, nil, nil, errChannel, false)

	require.True(t, reader.closed)
	require.Len(t, errChannel, 1)
	err := <-errChannel
	var appErr *types.Error
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, types.Graceful, appErr.Kind())
}

func TestReadTopicContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader := &failingReader{readErr: func() error {
		cancel()
		return ctx.Err()
	}}
	errChannel := make(chan error, 1)

	ReadTopic(ctx, StreamInfo{}, reader, nil, nil, nil, nil, errChannel, false)

	require.True(t, reader.closed)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Empty(t, errChannel)
}
