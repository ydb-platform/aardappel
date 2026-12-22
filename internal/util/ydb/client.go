package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"go.uber.org/zap"

	ydbZap "github.com/ydb-platform/ydb-go-sdk-zap"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func HandleRequestError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("query timed out: %w", err)
	} else {
		return err
	}
}

type TableClient struct {
	client         table.Client
	requestTimeout time.Duration
}

func (c *TableClient) Do(ctx context.Context, fn func(ctx context.Context, s table.Session) error, opts ...table.Option) error {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	err := c.client.Do(ctxWithTimeout, fn, opts...)
	if err != nil {
		return HandleRequestError(ctxWithTimeout, err)
	}
	return nil
}

func (c *TableClient) DoTx(ctx context.Context, fn func(ctx context.Context, tx table.TransactionActor) error) error {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	err := c.client.DoTx(ctxWithTimeout, fn)
	if err != nil {
		return HandleRequestError(ctxWithTimeout, err)
	}
	return nil
}

type TopicReader struct {
	reader         *topicreader.Reader
	client         topic.Client
	path           string
	consumer       string
	requestTimeout time.Duration
}

func (r *TopicReader) Close(ctx context.Context) error {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, r.requestTimeout)
	defer cancel()
	err := r.reader.Close(ctxWithTimeout)
	if err != nil {
		return HandleRequestError(ctxWithTimeout, err)
	}
	return nil
}

func (r *TopicReader) ReadMessage(ctx context.Context) (*topicreader.Message, error) {
	return r.reader.ReadMessage(ctx)
}

func (r *TopicReader) Commit(ctx context.Context, msg *topicreader.Message) error {
	err := r.reader.Commit(ctx, msg)
	if err != nil {
		return HandleRequestError(ctx, err)
	}
	return nil
}

func (r *TopicReader) CommitOffset(ctx context.Context, partitionID int64, offset int64) error {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, r.requestTimeout)
	defer cancel()
	err := r.client.CommitOffset(ctxWithTimeout, r.path, partitionID, r.consumer, offset,
		topicoptions.WithCommitOffsetReadSessionID(r.reader.ReadSessionID()))
	if err != nil {
		return HandleRequestError(ctxWithTimeout, err)
	}
	return nil
}

type TopicWriter struct {
	writer         *topicwriter.Writer
	requestTimeout time.Duration
}

func (w *TopicWriter) Write(ctx context.Context, msg string) error {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, w.requestTimeout)
	defer cancel()
	err := w.writer.Write(ctxWithTimeout,
		topicwriter.Message{Data: strings.NewReader(msg)},
	)
	if err != nil {
		return HandleRequestError(ctxWithTimeout, err)
	}
	return nil
}

type TopicClient struct {
	client         topic.Client
	requestTimeout time.Duration
}

func (c *TopicClient) StartReader(consumer string, path string, opts ...topicoptions.ReaderOption) (*TopicReader, error) {
	reader, err := c.client.StartReader(consumer, topicoptions.ReadTopic(path), opts...)
	if err != nil {
		return nil, err
	}
	var topicReader TopicReader
	topicReader.reader = reader
	topicReader.client = c.client
	topicReader.path = path
	topicReader.consumer = consumer
	topicReader.requestTimeout = c.requestTimeout
	return &topicReader, nil
}

func (c *TopicClient) StartWriter(path string) (*TopicWriter, error) {
	writer, err := c.client.StartWriter(path)
	if err != nil {
		return nil, err
	}
	var topicWriter TopicWriter
	topicWriter.writer = writer
	topicWriter.requestTimeout = c.requestTimeout
	return &topicWriter, nil
}

func (c *TopicClient) Describe(ctx context.Context, path string) (topictypes.TopicDescription, error) {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	desc, err := c.client.Describe(ctxWithTimeout, path)
	if err != nil {
		return topictypes.TopicDescription{}, HandleRequestError(ctxWithTimeout, err)
	}
	return desc, nil
}

type YdbClient struct {
	driver      *ydb.Driver
	TableClient *TableClient
	TopicClient *TopicClient
}

func NewYdbClient(ctx context.Context, logger *zap.Logger, connectionString string, requestTimeout time.Duration, opts ...ydb.Option) (*YdbClient, error) {
	opts = append(opts, ydbZap.WithTraces(logger, trace.DetailsAll))
	driver, err := ydb.Open(ctx, connectionString, opts...)
	if err != nil {
		return nil, HandleRequestError(ctx, err)
	}
	tableClient := TableClient{client: driver.Table(), requestTimeout: requestTimeout}
	topicClient := TopicClient{client: driver.Topic(), requestTimeout: requestTimeout}
	return &YdbClient{driver: driver, TableClient: &tableClient, TopicClient: &topicClient}, nil
}

func (c *YdbClient) CheckConnectivity(ctx context.Context) error {
	_, err := c.driver.Discovery().Discover(ctx)
	if err != nil {
		return err
	}
	// SDK v3.132.0 can drop the context error when discovery times out.
	return ctx.Err()
}

func (c *YdbClient) GetDriver() *ydb.Driver {
	return c.driver
}
