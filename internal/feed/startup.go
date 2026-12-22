package feed

import (
	"context"
	"fmt"
	"os"
	"time"

	"aardappel/internal/auth"
	configInit "aardappel/internal/config"
	"aardappel/internal/dst_table"
	"aardappel/internal/hb_tracker"
	"aardappel/internal/pmon"
	processor "aardappel/internal/processor"
	"aardappel/internal/util/misc"
	"aardappel/internal/util/xlog"
	client "aardappel/internal/util/ydb"
	"aardappel/internal/util/ydb/ydb_locker"

	"github.com/google/uuid"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	ydbTypes "github.com/ydb-platform/ydb-go-sdk/v3/table/types"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// AcquiredFeed contains the resources needed to run one owned feed.
type AcquiredFeed struct {
	Metrics     *pmon.PromMon
	Feed        configInit.Feed
	Source      *client.YdbClient
	Destination *client.YdbClient
	Locker      *ydb_locker.Locker
	Context     context.Context
	Cleanup     func()
}

// AcquireFeed prepares destinations, acquires ownership, and connects to the selected source.
func AcquireFeed(ctx context.Context, logger *zap.Logger, config configInit.Config, server *pmon.PromServer) *AcquiredFeed {
	ctx, cancel := context.WithCancel(ctx)
	ready := false
	defer func() {
		if !ready {
			cancel()
		}
	}()
	hostname, _ := os.Hostname()
	owner := fmt.Sprintf("lock_%s_%s", hostname, uuid.New().String())
	candidates, connections := prepareFeeds(ctx, logger, config, owner)
	if ctx.Err() != nil {
		return nil
	}
	if len(candidates) == 0 {
		xlog.Fatal(ctx, "No feeds passed startup checks; exiting", zap.Int("configured_feeds", len(config.Feeds)))
	}
	xlog.Info(ctx, "Feed startup checks completed", zap.Int("feed_count", len(config.Feeds)))
	allFeedsHealthy := len(candidates) == len(config.Feeds)
	selected, acquired := SelectAnyFeed(ctx, candidates, allFeedsHealthy && config.WaitForFeed, defaultLockCheckInterval)
	if !acquired {
		if ctx.Err() == nil && !allFeedsHealthy {
			xlog.Fatal(ctx, "No feed lock acquired within the startup wait limit and some feeds failed startup checks; exiting", zap.Int("eligible_feeds", len(candidates)), zap.Int("configured_feeds", len(config.Feeds)))
		}
		return nil
	}
	feed, locker := selected.Feed, selected.Locker
	lockChannel := locker.LockerContext(ctx)
	// free resources
	for clusterID, connection := range connections {
		if clusterID == feed.Destination || clusterID == feed.Source {
			continue
		}
		closeCtx, closeCancel := context.WithTimeout(context.Background(), config.YDBRequestTimeout)
		if err := connection.Client.GetDriver().Close(closeCtx); err != nil {
			xlog.Warn(ctx, "Unable to close unused destination connection", zap.String("cluster_id", clusterID), zap.Error(err))
		}
		closeCancel()
		delete(connections, clusterID)
	}
	source, err := config.ClusterByID(feed.Source)
	if err != nil {
		xlog.Fatal(ctx, "Unable to resolve source cluster", zap.Error(err))
	}
	dstDb := connections[feed.Destination].Client
	xlog.Info(ctx, "Acquired feed lock", zap.String("feed_id", feed.ID))
	lockCtx, ok := <-lockChannel
	if !ok {
		xlog.Info(ctx, "aardappel has been shut down successfully")
		return nil
	}
	cleanup := func() {
		cancel()
		select {
		case <-lockChannel:
		case <-time.After(locker.Ttl):
			xlog.Fatal(ctx, "Timed out waiting for feed lock to be released", zap.String("feed_id", feed.ID), zap.Duration("timeout", locker.Ttl))
		}
	}
	var mon *pmon.PromMon
	if server != nil {
		mon = server.NewFeed(feed.ID)
	}
	srcConnection, exists := connections[feed.Source]
	if !exists {
		srcOpts, err := clusterOptions(lockCtx, source)
		if err != nil {
			xlog.Fatal(ctx, "Unable to configure source cluster authentication", zap.String("feed_id", feed.ID), zap.String("cluster_id", source.ID), zap.Error(err))
		}
		srcDb, err := client.NewYdbClient(lockCtx, logger, source.ConnectionString, config.YDBRequestTimeout, srcOpts...)
		if err != nil {
			xlog.Fatal(ctx, "Unable to connect to source cluster", zap.String("feed_id", feed.ID), zap.String("cluster_id", source.ID), zap.Error(err))
		}
		srcConnection = ClusterConnection{Client: srcDb, Options: srcOpts}
	}
	if config.CheckSourceConnectivity && !waitForSource(lockCtx, feed, mon, config.YDBRequestTimeout, sourceRetryInterval, srcConnection.Client.CheckConnectivity) {
		cleanup()
		return nil
	}
	xlog.Debug(ctx, "Connected to source cluster", zap.String("feed_id", feed.ID), zap.String("cluster_id", source.ID))
	ready = true
	return &AcquiredFeed{
		Feed:        feed,
		Source:      srcConnection.Client,
		Destination: dstDb,
		Locker:      locker,
		Context:     lockCtx,
		Metrics:     mon,
		Cleanup:     cleanup,
	}
}

const sourceRetryInterval = 5 * time.Second

func waitForSource(ctx context.Context, feed configInit.Feed, mon *pmon.PromMon, timeout, backoff time.Duration, check func(context.Context) error) bool {
	for ctx.Err() == nil {
		checkCtx, cancel := context.WithTimeout(ctx, timeout)
		err := check(checkCtx)
		cancel()
		if err == nil {
			return ctx.Err() == nil
		}
		if ctx.Err() != nil {
			return false
		}
		xlog.Warn(ctx, "Source connectivity check failed; retrying", zap.String("feed_id", feed.ID),
			zap.String("cluster_id", feed.Source), zap.Duration("backoff", backoff), zap.Error(err))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
			if mon != nil {
				mon.SourceConnectionRetry()
			}
		}
	}
	return false
}

const defaultLockCheckInterval = 5 * time.Second

func GetLockerRequestBuilder(tableName string) *ydb_locker.LockRequestBuilderImpl {
	return &ydb_locker.LockRequestBuilderImpl{
		TableName:          tableName,
		LockNameColumnName: "id",
		OwnerColumnName:    "lock_owner",
		DeadlineColumnName: "lock_deadline",
	}
}

func createReplicaStateTable(ctx context.Context, client *client.TableClient, stateTable string) error {
	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %v (id Utf8, step_id Uint64, tx_id Uint64, state Utf8, stage Utf8, "+
		"last_msg Utf8, lock_owner Utf8, lock_deadline Timestamp, PRIMARY KEY(id))", stateTable)
	return client.Do(ctx, func(ctx context.Context, s table.Session) error {
		return s.ExecuteSchemeQuery(ctx, query, nil)
	})
}

func initReplicaStateTable(ctx context.Context, client *client.TableClient, stateTable string, instanceId string) error {
	param := table.NewQueryParameters(
		table.ValueParam("$instanceId", ydbTypes.UTF8Value(instanceId)),
		table.ValueParam("$state", ydbTypes.UTF8Value(processor.REPLICATION_OK)),
		table.ValueParam("$stage", ydbTypes.UTF8Value(processor.STAGE_INITIAL_SCAN)),
	)
	initQuery := fmt.Sprintf("INSERT INTO %v (id, step_id, tx_id, state, stage) VALUES ($instanceId,0,0, $state, $stage)",
		stateTable)
	err := client.DoTx(ctx,
		func(ctx context.Context, tx table.TransactionActor) error {
			_, err := tx.Execute(ctx, initQuery, param)
			return err
		})

	if ydb.IsOperationError(err, Ydb.StatusIds_PRECONDITION_FAILED) {
		return nil
	}
	return err
}

type ClusterConnection struct {
	Client  *client.YdbClient
	Options []ydb.Option
}

func clusterOptions(ctx context.Context, cluster configInit.Cluster) ([]ydb.Option, error) {
	opts, err := auth.CreateYdbDriverAuthOptions(auth.AuthConfig{
		CredentialsFile:   cluster.OAuthFile,
		StaticToken:       cluster.StaticToken,
		ExchangerEndpoint: cluster.OAuthEndpoint,
	})
	if err != nil {
		return nil, err
	}
	if !cluster.ClientBalancer {
		opts = append(opts, ydb.WithBalancer(balancers.SingleConn()))
	}
	return opts, nil
}

func prepareFeeds(ctx context.Context, logger *zap.Logger, config configInit.Config, owner string) ([]Candidate, map[string]ClusterConnection) {
	clusterIdToStateTables := make(map[string]map[string]struct{})
	for i := range config.Feeds {
		feed := config.Feeds[i]
		tables := clusterIdToStateTables[feed.Destination]
		if tables == nil {
			tables = make(map[string]struct{})
			clusterIdToStateTables[feed.Destination] = tables
		}
		tables[feed.StateTable] = struct{}{}
	}

	connections := make(map[string]ClusterConnection)
	failedConnections := make(map[string]struct{})
	failedTables := make(map[string]map[string]struct{})
	for i := range config.Clusters {
		cluster := config.Clusters[i]
		stateTables, isDestination := clusterIdToStateTables[cluster.ID]
		if !isDestination {
			continue
		}
		opts, err := clusterOptions(ctx, cluster)
		if err != nil {
			xlog.Error(ctx, "Unable to configure destination cluster authentication", zap.String("cluster_id", cluster.ID), zap.Error(err))
			failedConnections[cluster.ID] = struct{}{}
			continue
		}
		db, err := client.NewYdbClient(ctx, logger, cluster.ConnectionString, config.YDBRequestTimeout, opts...)
		if err != nil {
			xlog.Error(ctx, "Unable to connect to destination cluster", zap.String("cluster_id", cluster.ID), zap.Error(err))
			failedConnections[cluster.ID] = struct{}{}
			continue
		}
		connections[cluster.ID] = ClusterConnection{Client: db, Options: opts}

		clusterFailedTables := failedTables[cluster.ID]
		if clusterFailedTables == nil {
			clusterFailedTables = make(map[string]struct{})
			failedTables[cluster.ID] = clusterFailedTables
		}
		for stateTable := range stateTables {
			if err := createReplicaStateTable(ctx, db.TableClient, stateTable); err != nil {
				xlog.Error(ctx, "Unable to create replication state table", zap.String("cluster_id", cluster.ID), zap.String("state_table", stateTable), zap.Error(err))
				clusterFailedTables[stateTable] = struct{}{}
			}
		}
	}

	destinationToTargetTables := make(map[string]map[string]struct{})
	candidates := make([]Candidate, 0, len(config.Feeds))
	for i := range config.Feeds {
		feed := config.Feeds[i]
		destinationConnection, connected := connections[feed.Destination]
		if !connected {
			continue
		}
		destinationClient := destinationConnection.Client
		stateTable := feed.StateTable
		if _, tableFailed := failedTables[feed.Destination][stateTable]; tableFailed {
			xlog.Error(ctx, "Skipping feed because its replication state table could not be created", zap.String("feed_id", feed.ID), zap.String("cluster_id", feed.Destination), zap.String("state_table", stateTable))
			continue
		}
		if err := initReplicaStateTable(ctx, destinationClient.TableClient, stateTable, feed.InstanceId); err != nil {
			xlog.Error(ctx, "Unable to initialize replication state; skipping feed", zap.String("feed_id", feed.ID), zap.String("cluster_id", feed.Destination), zap.String("state_table", stateTable), zap.String("instance_id", feed.InstanceId), zap.Error(err))
			continue
		}
		if _, sourceFailed := failedConnections[feed.Source]; sourceFailed {
			xlog.Error(ctx, "Skipping feed because its source cluster connection could not be prepared", zap.String("feed_id", feed.ID), zap.String("cluster_id", feed.Source))
			continue
		}

		targetTables := destinationToTargetTables[feed.Destination]
		if targetTables == nil {
			targetTables = make(map[string]struct{})
			destinationToTargetTables[feed.Destination] = targetTables
		}
		hasMissedTable := false
		for j := range feed.Streams {
			stream := feed.Streams[j]
			if _, checked := targetTables[stream.DstTable]; checked {
				continue
			}
			if _, err := dst_table.DescribeTable(ctx, destinationClient.TableClient, stream.DstTable); err != nil {
				xlog.Error(ctx, "Unable to describe destination table", zap.String("feed_id", feed.ID), zap.String("cluster_id", feed.Destination), zap.String("table", stream.DstTable), zap.Error(err))
				hasMissedTable = true
				continue
			}
			targetTables[stream.DstTable] = struct{}{}
		}
		if hasMissedTable {
			xlog.Error(ctx, "Skipping feed because one or more destination tables could not be described", zap.String("feed_id", feed.ID), zap.String("cluster_id", feed.Destination))
			continue
		}

		storage := &ydb_locker.YdbLockStorage{Db: destinationClient.GetDriver(), ReqBuilder: GetLockerRequestBuilder(stateTable)}
		ttl := time.Duration(feed.MaxExpHbInterval*2) * time.Second
		candidates = append(candidates, Candidate{Feed: feed, Locker: ydb_locker.NewLocker(storage, feed.InstanceId, owner, ttl)})
	}
	return candidates, connections
}

// DescribeTopics loads partition counts and monitoring tags for a feed.
func DescribeTopics(ctx context.Context, feed configInit.Feed, srcDb *client.TopicClient, maxConcurrent int) hb_tracker.TopicPartsCount {
	group, describeCtx := errgroup.WithContext(ctx)
	group.SetLimit(maxConcurrent)
	streams := make([]hb_tracker.StreamCfg, len(feed.Streams))
	for i, stream := range feed.Streams {
		if describeCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			desc, err := srcDb.Describe(describeCtx, stream.SrcTopic)
			if err != nil {
				return fmt.Errorf("topic %q: %w", stream.SrcTopic, err)
			}

			monTag := misc.TernaryIf(len(stream.MonTag) > 0, stream.MonTag, stream.SrcTopic)
			streams[i] = hb_tracker.StreamCfg{PartitionsCount: len(desc.Partitions), MonTag: monTag}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		xlog.Fatal(ctx, "Unable to describe topic", zap.Error(err))
	}
	if err := ctx.Err(); err != nil {
		xlog.Fatal(ctx, "Unable to describe topics", zap.Error(err))
	}

	topics := hb_tracker.NewTopicPartsCount()
	for i, stream := range streams {
		topics.TopicPartsCountMap[i] = stream
		topics.TotalPartsCount += stream.PartitionsCount
	}

	return *topics
}
