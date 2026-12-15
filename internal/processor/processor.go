package processor

import (
	"aardappel/internal/config"
	"aardappel/internal/dst_table"
	"aardappel/internal/hb_tracker"
	"aardappel/internal/tx_queue"
	"aardappel/internal/types"
	"aardappel/internal/util/key_serializer"
	"aardappel/internal/util/xlog"
	client "aardappel/internal/util/ydb"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/result/named"
	ydbTypes "github.com/ydb-platform/ydb-go-sdk/v3/table/types"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicreader"
	"go.uber.org/zap"
)

const REPLICATION_OK = "OK"
const REPLICATION_FATAL_ERROR = "FATAL_ERROR"

const STAGE_UNDEFINED = "UNDEFINED"
const STAGE_INITIAL_SCAN = "INITIAL_SCAN"
const STAGE_RUN = "RUN"

type AtopmicPos struct {
	value atomic.Value
}

func NewAtopmicPos() *AtopmicPos {
	a := &AtopmicPos{}
	return a
}

func (pos *AtopmicPos) Load() types.Position {
	return pos.value.Load().(types.Position)
}

func (pos *AtopmicPos) Store(value types.Position) {
	pos.value.Store(value)
}

type Processor struct {
	messages        messageQueue
	hbTracker       *hb_tracker.HeartBeatTracker
	txQueue         *tx_queue.TxQueue
	dstServerClient *client.TableClient
	lastPosition    *AtopmicPos
	stateStoreQuery string
	stateTablePath  string
	instanceId      string
	stage           string
	initialScanPos  *types.Position
	keyFilter       KeyFilter

	commitOffsetMode  bool
	legacyInitialScan bool
	ydbRequestTimeout time.Duration

	// These fields are used only when commit_offset_mode is true.
	offsetProgressByStream     map[types.ElementaryStreamId]*partitionOffsetProgress
	streamsWithOffsetsToCommit map[types.ElementaryStreamId]struct{}
	commitTasks                chan offsetCommitTask
	topicReaders               []offsetCommitter
}

type partitionOffsetProgress struct {
	readyToCommitOffset  int64                       // End of the contiguous processed part.
	queuedToCommitOffset int64                       // Last offset sent to the commit worker.
	pendingOffsets       map[int64]types.TopicOffset // Processed messages waiting for earlier offsets.
}

type PerTableStats struct {
	ModificationsCount int
}

type RequestStats struct {
	ModificationsCount int
	RequestSize        int
	PerTableStats      []PerTableStats
}

type ReplicationStats struct {
	ModificationsCount      int
	LastHeartBeat           types.Position
	CommitDurationMs        int64
	RequestSize             int
	QuorumWaitingDurationMs int64
	PerTableStats           []PerTableStats
}

type Channel interface {
	EnqueueTx(ctx context.Context, data types.TxData) error
	EnqueueHb(ctx context.Context, heartbeat types.HbData) error
	EnqueueProcessedOffset(ctx context.Context, readerId uint32, offset types.TopicOffset)
	SaveReplicationState(ctx context.Context, state string, lastError string) error
}

type ConflictHandler interface {
	// returns
	// -1 - not found
	//  0 - skip
	//  1 - appply
	Handle(ctx context.Context, topicPath string, serializeKey string, step uint64, txId uint64) int
}

type Cmd struct {
	InstanceId string            `json:"aardapel_instance_id"`
	Key        []json.RawMessage `json:"key"`
	TS         []uint64          `json:"ts"`
	Action     string            `json:"action"`
	Path       string            `json:"path"`
}

type CmdQueueConflictHandler struct {
	InstanceId string
	Path       string
	Consumer   string
	Topic      *client.TopicClient
	Lock       sync.Mutex
}

func NewCmdQueueConflictHandler(ctx context.Context, instanceId string, path string, consumer string, topic *client.TopicClient) *CmdQueueConflictHandler {
	var handler CmdQueueConflictHandler
	handler.InstanceId = instanceId
	handler.Path = path
	handler.Consumer = consumer
	handler.Topic = topic
	return &handler
}

type DLQueue struct {
	Writer *client.TopicWriter
	Lock   sync.Mutex
}

func NewDlQueue(ctx context.Context, writer *client.TopicWriter) *DLQueue {
	var queue DLQueue
	queue.Writer = writer
	return &queue
}

func (queue *DLQueue) Write(ctx context.Context, msg string) error {
	queue.Lock.Lock()
	err := queue.Writer.Write(ctx, msg)
	if err != nil {
		xlog.Error(ctx, "Unable to write into dead letter queue", zap.Error(err), zap.String("msg", msg))
	}
	queue.Lock.Unlock()
	return nil
}

func readWithTimeout(ctx context.Context, reader *client.TopicReader) (*topicreader.Message, error, bool) {
	timingCtx, cancel := context.WithTimeout(ctx, time.Second*5)
	defer cancel()
	msg, err := reader.ReadMessage(timingCtx)
	if timingCtx.Err() != nil {
		return nil, nil, true
	}
	return msg, err, false
}

func (this *CmdQueueConflictHandler) Handle(ctx context.Context, streamTopicPath string, key string, step uint64, txId uint64) int {
	this.Lock.Lock()
	defer this.Lock.Unlock()

	reader, err := this.Topic.StartReader(this.Consumer, this.Path)
	if err != nil {
		xlog.Fatal(ctx, "Unable to read from specified command topic",
			zap.String("consumer", this.Consumer),
			zap.String("src_topic", this.Path),
			zap.Error(err))
		return -1
	}

	defer func() {
		err := reader.Close(ctx)
		xlog.Error(ctx, "stop reader call returns", zap.Error(err))
	}()

	//TODO: Move to common place
	serializeKey := func(key []json.RawMessage) (string, error) {
		data, err := json.Marshal(key)
		if err != nil {
			return "undefined", err
		}
		return string(data), nil
	}

	var lastCmd *Cmd
	for ctx.Err() == nil {
		msg, err, timeout := readWithTimeout(ctx, reader)
		if timeout == true {
			break
		}

		if err != nil {
			xlog.Error(ctx, "Unable to read message", zap.Error(err))
			return -1
		}
		jsonData, err := io.ReadAll(msg)
		if err != nil {
			xlog.Error(ctx, "Unable to read all", zap.Error(err))
			return -1
		}

		var cmd Cmd
		err = json.Unmarshal(jsonData, &cmd)
		if err != nil || len(cmd.TS) != 2 {
			xlog.Error(ctx, "Unable to parse command", zap.ByteString("json", jsonData), zap.Error(err))
			continue
		}

		cmdKey, err := serializeKey(cmd.Key)
		if err != nil {
			xlog.Error(ctx, "Unable to serialize key from command, skip the command", zap.Error(err))
			continue
		}

		if cmd.InstanceId == this.InstanceId && cmd.Path == streamTopicPath && cmdKey == key && step == cmd.TS[0] && txId == cmd.TS[1] {
			if cmd.Action != "skip" && cmd.Action != "apply" {
				xlog.Debug(ctx, "invalid command", zap.String("action", cmd.Action))
			} else {
				xlog.Debug(ctx, "External instruction found",
					zap.String("topic", cmd.Path),
					zap.String("key", cmdKey),
					zap.Uint64("step", cmd.TS[0]),
					zap.Uint64("txId", cmd.TS[1]),
					zap.String("action", cmd.Action))

				lastCmd = &cmd
			}
		}
	}
	if lastCmd != nil {
		if lastCmd.Action == "skip" {
			return 0
		}
		if lastCmd.Action == "apply" {
			return 1
		}
	}
	return -1
}

type TxBatch struct {
	TxData   []types.TxData
	Position types.Position
	HBs      []types.HbData
}

func createStateStoreQuery(stateTable string) string {
	return fmt.Sprintf(`
UPSERT INTO
    %v
    (id, step_id, tx_id, stage)
VALUES
    ($instanceId, $stateStepId, $stateTxId, $stage);
`, stateTable)
}

type NoInstance struct {
	instanceId string
}

func (e *NoInstance) Error() string {
	return "No instance id found" + e.instanceId
}

type ReplicationState struct {
	stage    string
	position types.Position
}

func selectReplicationState(ctx context.Context, client *client.TableClient, stateTablePath string, instanceId string) (ReplicationState, error) {
	param := table.NewQueryParameters(
		table.ValueParam("$instanceId", ydbTypes.UTF8Value(instanceId)),
	)
	stateQuery := fmt.Sprintf("SELECT step_id, tx_id, state, stage, last_msg FROM %v WHERE id = $instanceId;", stateTablePath)
	var step *uint64
	var txId *uint64
	var state *string
	var lastMsg *string
	var stage *string

	err := client.DoTx(ctx,
		func(ctx context.Context, tx table.TransactionActor) error {
			res, err := tx.Execute(ctx, stateQuery, param)
			if err != nil {
				return err
			}
			res.NextResultSet(ctx)
			if res.NextRow() == false {
				return &NoInstance{instanceId}
			}
			return res.ScanNamed(
				named.Optional("step_id", &step),
				named.Optional("tx_id", &txId),
				named.Optional("state", &state),
				named.Optional("stage", &stage),
				named.Optional("last_msg", &lastMsg),
			)
		})

	if err != nil {
		return ReplicationState{position: types.Position{0, 1}, stage: STAGE_UNDEFINED}, fmt.Errorf("unable to get state table: %v %w", stateTablePath, err)
	}

	if state == nil {
		return ReplicationState{position: types.Position{0, 1}, stage: STAGE_UNDEFINED}, fmt.Errorf("State is not set in the state table")
	}

	if step == nil || txId == nil {
		return ReplicationState{position: types.Position{0, 1}, stage: STAGE_UNDEFINED}, fmt.Errorf("virtual timestamp is not set in the state table")
	}

	if *state != REPLICATION_OK {
		return ReplicationState{position: types.Position{0, 1}, stage: STAGE_UNDEFINED}, fmt.Errorf("Stored replication status is not ok. last_msg: %s, state: %s", *lastMsg, *state)
	}

	return ReplicationState{position: types.Position{*step, *txId}, stage: *stage}, err
}

func NewProcessor(ctx context.Context, streamLayout hb_tracker.TopicPartsCount, stateTablePath string, tableClient *client.TableClient, instanceId string, filter *config.KeyFilter, commitOffsetMode bool, maxConcurrentOffsetCommits int, legacyReaderScheduling bool, legacyInitialScan bool, ydbRequestTimeout time.Duration) (*Processor, error) {
	var p Processor
	p.commitOffsetMode = commitOffsetMode
	p.legacyInitialScan = legacyInitialScan
	p.hbTracker = hb_tracker.NewHeartBeatTracker(streamLayout)
	p.messages = newMessageQueue(streamLayout, 1000, legacyReaderScheduling)
	p.txQueue = tx_queue.NewTxQueue()
	p.dstServerClient = tableClient
	p.ydbRequestTimeout = ydbRequestTimeout
	p.stateStoreQuery = createStateStoreQuery(stateTablePath)
	p.stateTablePath = stateTablePath
	p.instanceId = instanceId
	p.lastPosition = NewAtopmicPos()

	if len(instanceId) == 0 {
		return nil, errors.New("instance_id must be set")
	}

	state, err := selectReplicationState(ctx, p.dstServerClient, stateTablePath, p.instanceId)

	if err != nil {
		return nil, err
	}
	p.lastPosition.Store(state.position)
	p.stage = state.stage

	if filter != nil {
		p.keyFilter, err = NewYdbMemoryKeyFilter(ctx, p.dstServerClient, filter.Path, instanceId)
		if err != nil {
			xlog.Error(ctx, "unable to construct key filter", zap.Error(err))
			return nil, err
		}
		xlog.Debug(ctx, "key filter created", zap.Uint64("blocked keys", p.keyFilter.GetBlockedKeysCount()))
	}

	xlog.Info(ctx, "processor created",
		zap.String("stage", state.stage),
		zap.Uint64("last step:", state.position.Step),
		zap.Uint64("last tx_id:", state.position.TxId))

	if commitOffsetMode {
		p.offsetProgressByStream = make(map[types.ElementaryStreamId]*partitionOffsetProgress)
		p.commitTasks = make(chan offsetCommitTask, 1000)
		p.topicReaders = make([]offsetCommitter, len(streamLayout.TopicPartsCountMap))
		go runOffsetCommitter(ctx, p.commitTasks, p.topicReaders, maxConcurrentOffsetCommits)
	}

	return &p, err
}

func (processor *Processor) StartHbGuard(ctx context.Context, timeout uint32, metrics hb_tracker.GuardMetrics) {
	processor.hbTracker.StartHbGuard(ctx, timeout, metrics)
}

func (processor *Processor) Enqueue(ctx context.Context, readerID uint32, fn func() error) {
	processor.messages.Enqueue(ctx, readerID, fn)
}

func (processor *Processor) registerOffset(readerId uint32, offset types.TopicOffset) *partitionOffsetProgress {
	key := types.ElementaryStreamId{ReaderId: readerId, PartitionId: offset.PartitionId}
	progress, ok := processor.offsetProgressByStream[key]
	if !ok {
		progress = &partitionOffsetProgress{
			readyToCommitOffset:  offset.StartOffset,
			queuedToCommitOffset: offset.StartOffset,
			pendingOffsets:       make(map[int64]types.TopicOffset),
		}
		processor.offsetProgressByStream[key] = progress
	}
	return progress
}

func (processor *Processor) markOffsetProcessed(readerId uint32, offset types.TopicOffset) {
	progress := processor.registerOffset(readerId, offset)
	if offset.Offset < progress.readyToCommitOffset {
		return
	}
	if offset.StartOffset != progress.readyToCommitOffset {
		progress.pendingOffsets[offset.StartOffset] = offset
		return
	}

	for {
		progress.readyToCommitOffset = offset.Offset + 1
		nextOffset, ok := progress.pendingOffsets[progress.readyToCommitOffset]
		if !ok {
			break
		}
		delete(progress.pendingOffsets, progress.readyToCommitOffset)
		offset = nextOffset
	}
	if processor.streamsWithOffsetsToCommit == nil {
		processor.streamsWithOffsetsToCommit = make(map[types.ElementaryStreamId]struct{})
	}
	processor.streamsWithOffsetsToCommit[types.ElementaryStreamId{ReaderId: readerId, PartitionId: offset.PartitionId}] = struct{}{}
}

func (processor *Processor) scheduleOffsetCommits(ctx context.Context) {
	for key := range processor.streamsWithOffsetsToCommit {
		progress := processor.offsetProgressByStream[key]
		if progress.readyToCommitOffset <= progress.queuedToCommitOffset {
			continue
		}
		select {
		case processor.commitTasks <- offsetCommitTask{stream: key, offset: progress.readyToCommitOffset}:
			progress.queuedToCommitOffset = progress.readyToCommitOffset
			delete(processor.streamsWithOffsetsToCommit, key)
		case <-ctx.Done():
			return
		default:
			return
		}
	}
}

func (processor *Processor) RegisterTopicReader(readerID uint32, reader offsetCommitter) {
	processor.topicReaders[readerID] = reader
}

func (processor *Processor) EnqueueProcessedOffset(ctx context.Context, readerId uint32, offset types.TopicOffset) {
	processor.Enqueue(ctx, readerId, func() error {
		processor.markOffsetProcessed(readerId, offset)
		return nil
	})
}

func (processor *Processor) completeHb(hb types.HbData) error {
	if processor.commitOffsetMode {
		processor.markOffsetProcessed(hb.StreamId.ReaderId, *hb.TopicOffset)
		return nil
	}
	return hb.CommitTopic()
}

func (processor *Processor) EnqueueHb(ctx context.Context, hb types.HbData) error {
	// Skip all before we already processed
	lastPosition := processor.lastPosition.Load()
	xlog.Debug(ctx, "got hb", zap.Uint64("step", hb.Step), zap.Uint64("tx_id", hb.TxId),
		zap.Uint32("reader_id", hb.StreamId.ReaderId),
		zap.Int64("partition_id:", hb.StreamId.PartitionId),
		zap.Bool("willSkip", types.NewPosition(hb).LessThan(lastPosition)))
	if !processor.commitOffsetMode && types.NewPosition(hb).LessThan(lastPosition) {
		err := hb.CommitTopic()
		if err != nil {
			errMsg := fmt.Sprintf("EnqueueHb: Unable to commit topic")
			return types.ReturnError(ctx, err, errMsg)
		}
		xlog.Debug(ctx, "skip old hb",
			zap.Uint64("step", hb.Step),
			zap.Uint64("tx_id", hb.TxId))
		return nil
	}
	fn := func() error {
		if processor.commitOffsetMode {
			processor.registerOffset(hb.StreamId.ReaderId, *hb.TopicOffset)
			if types.NewPosition(hb).LessThan(lastPosition) {
				xlog.Debug(ctx, "skip old hb",
					zap.Uint64("step", hb.Step),
					zap.Uint64("tx_id", hb.TxId))
				return processor.completeHb(hb)
			}
		}
		lastPosition := processor.lastPosition.Load()
		if types.NewPosition(hb).LessThan(lastPosition) {
			xlog.Warn(ctx, "suspicious behaviour, hb with timestamp less then our last committed timestamp has been "+
				"enqueued just during our commit",
				zap.Uint64("step", hb.Step),
				zap.Uint64("tx_id", hb.TxId),
				zap.Uint32("reader_id", hb.StreamId.ReaderId),
				zap.Int64("partition_id", hb.StreamId.PartitionId),
				zap.Uint64("our_step", lastPosition.Step),
				zap.Uint64("our_tx_id", lastPosition.TxId))
			err := processor.completeHb(hb)
			if err != nil {
				errMsg := fmt.Sprintf("EnqueueHb: Unable to commit topic")
				return types.ReturnError(ctx, err, errMsg)
			}
			return nil
		}
		completed, err := processor.hbTracker.AddHb(ctx, hb)
		if err != nil || completed == nil {
			return err
		}
		return processor.completeHb(*completed)
	}

	processor.messages.EnqueueHb(ctx, hb, fn)
	return nil
}

func (processor *Processor) SaveReplicationState(ctx context.Context, status string, lastError string) error {
	param := table.NewQueryParameters(
		table.ValueParam("$instanceId", ydbTypes.UTF8Value(processor.instanceId)),
		table.ValueParam("$state", ydbTypes.UTF8Value(status)),
		table.ValueParam("$lastError", ydbTypes.UTF8Value(lastError)),
	)

	stopQuery := fmt.Sprintf("UPSERT INTO %v (id, state, last_msg) VALUES ($instanceId,$state,$lastError)",
		processor.stateTablePath)

	return processor.dstServerClient.DoTx(ctx,
		func(ctx context.Context, tx table.TransactionActor) error {
			_, err := tx.Execute(ctx, stopQuery, param)
			return err
		})
}

func (processor *Processor) completeTx(tx types.TxData) error {
	if !processor.commitOffsetMode {
		return tx.CommitTopic()
	}
	processor.markOffsetProcessed(tx.TableId, *tx.TopicOffset)
	return nil
}

func (processor *Processor) EnqueueTx(ctx context.Context, tx types.TxData) error {
	// Skip all before we already processed
	lastPosition := processor.lastPosition.Load()
	xlog.Debug(ctx, "got tx", zap.Uint64("step", tx.Step),
		zap.Uint64("txId", tx.TxId),
		zap.Uint32("reader_id", tx.TableId),
		zap.Bool("willSkip", (types.Position{tx.Step, tx.TxId}.LessThan(lastPosition))))
	if !processor.commitOffsetMode && (types.Position{tx.Step, tx.TxId}.LessThan(lastPosition)) {
		err := tx.CommitTopic()
		if err != nil {
			errMsg := fmt.Sprintf("EnqueueTx: Unable to commit topic")
			return types.ReturnError(ctx, err, errMsg)
		}
		xlog.Debug(ctx, "skip old tx",
			zap.Uint64("step", tx.Step),
			zap.Uint64("tx_id", tx.TxId))
		return nil
	}
	fn := func() error {
		if processor.commitOffsetMode {
			processor.registerOffset(tx.TableId, *tx.TopicOffset)
			if (types.Position{tx.Step, tx.TxId}.LessThan(lastPosition)) {
				xlog.Debug(ctx, "skip old tx",
					zap.Uint64("step", tx.Step),
					zap.Uint64("tx_id", tx.TxId))
				return processor.completeTx(tx)
			}
		}
		lastPosition := processor.lastPosition.Load()
		if (types.Position{tx.Step, tx.TxId}.LessThan(lastPosition)) {
			xlog.Warn(ctx, "suspicious behaviour, tx with timestamp less then our last committed timestamp has been"+
				"enqueued just during our commit",
				zap.Uint64("step", tx.Step),
				zap.Uint64("tx_id", tx.TxId),
				zap.Uint64("our_step", lastPosition.Step),
				zap.Uint64("our_tx_id", lastPosition.TxId))
			err := processor.completeTx(tx)
			if err != nil {
				errMsg := fmt.Sprintf("EnqueueTx: Unable to commit topic")
				return types.ReturnError(ctx, err, errMsg)
			}
			if processor.commitOffsetMode {
				return nil
			}
		}
		processor.txQueue.PushTx(tx)
		return nil
	}

	processor.Enqueue(ctx, tx.TableId, fn)
	return nil
}

func (processor *Processor) getQueryRequestSize(query dst_table.PushQuery) int {
	var size int
	size += len(query.Query)
	size += len(query.Parameters.String())
	return size
}

func (processor *Processor) isSkippedByFilterAction(ctx context.Context, tx *types.TxData, tablePath string) bool {
	if processor.keyFilter == nil {
		return false
	}
	return processor.keyFilter.Filter(ctx, key_serializer.Serialize(tx.KeyValues, tablePath, key_serializer.FmtRaw))
}

func (processor *Processor) assignTxsToDstTables(ctx context.Context, txs []types.TxData, dstTables []*dst_table.DstTable) (dst_table.PushQuery, RequestStats, error) {
	txDataPerTable := make([][]types.TxData, len(dstTables))
	for i := 0; i < len(txs); i++ {
		if processor.isSkippedByFilterAction(ctx, &txs[i], dstTables[txs[i].TableId].GetTablePath()) {
			continue
		}
		txDataPerTable[txs[i].TableId] = append(txDataPerTable[txs[i].TableId], txs[i])
	}
	if len(txDataPerTable) != len(dstTables) {
		return dst_table.PushQuery{}, RequestStats{}, fmt.Errorf("Count of tables in dst database and count of tables in the txs mismatched, txDataPertabe: %d, dstTable: %d",
			len(txDataPerTable), len(dstTables))
	}
	var query dst_table.PushQuery
	var modifications int
	perTableStats := make([]PerTableStats, len(txDataPerTable))
	for i := 0; i < len(txDataPerTable); i++ {
		q, err := dstTables[i].GenQuery(ctx, txDataPerTable[i], i)
		if err != nil {
			return dst_table.PushQuery{}, RequestStats{}, fmt.Errorf("%w; Unable to generate query", err)
		}
		query.Query += q.Query
		count := len(txDataPerTable[i])
		perTableStats[i].ModificationsCount = count
		modifications += count
		query.Parameters = append(query.Parameters, q.Parameters...)
	}
	size := processor.getQueryRequestSize(query)
	xlog.Debug(ctx, "Query to perform", zap.String("query", query.Query))

	return query, RequestStats{modifications, size, perTableStats}, nil
}

const messageWaitTimeout = 5 * time.Second

func (processor *Processor) doEvent(ctx context.Context) error {
	var apply func() error
	for apply == nil {
		apply = processor.messages.WaitNext(ctx, messageWaitTimeout)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if apply == nil {
			xlog.Debug(ctx, "No event received for 5 seconds; continuing to wait",
				zap.String("instance_id", processor.instanceId),
				zap.String("stage", processor.stage))
		}
	}
	if err := apply(); err != nil {
		return types.ReturnError(ctx, err, "Processor.doEvent: Unable to push event")
	}
	if processor.commitOffsetMode {
		processor.scheduleOffsetCommits(ctx)
	}
	return nil
}

func (processor *Processor) doAvailableEvents(ctx context.Context, upTo int) error {
	for range upTo {
		apply := processor.messages.WaitNext(ctx, 0)
		if apply == nil {
			break
		}
		if err := apply(); err != nil {
			errMsg := fmt.Sprintf("Processor.doAvailableEvents: Unable to push event")
			return types.ReturnError(ctx, err, errMsg)
		}
	}
	if processor.commitOffsetMode {
		processor.scheduleOffsetCommits(ctx)
	}
	return nil
}

func (processor *Processor) readUntilAnyQuorum(ctx context.Context) (types.Position, error) {
	if err := processor.doAvailableEvents(ctx, 1000); err != nil {
		return types.Position{}, types.ReturnError(ctx, err, "Processor.readUntilAnyQuorum")
	}
	for ctx.Err() == nil {
		hb, ready := processor.hbTracker.GetQuorum()
		if ready {
			xlog.Debug(ctx, "Got hb quorum", zap.Any("step", hb.Step), zap.Any("tx_id", hb.TxId))
			return hb, nil
		}
		// No quorum yet: wait for one event and check again without a polling sleep.
		if err := processor.doEvent(ctx); err != nil {
			return types.Position{}, types.ReturnError(ctx, err, "Processor.readUntilAnyQuorum")
		}
	}
	return types.Position{}, ctx.Err()
}

func (processor *Processor) getHbQuorum(ctx context.Context) (*types.Position, error) {
	// Try to get any quorum.
	err := processor.doAvailableEvents(ctx, 1000)
	if err != nil {
		errMsg := fmt.Sprintf("Processor.getHbQuorum")
		return nil, types.ReturnError(ctx, err, errMsg)
	}
	hb, ok := processor.hbTracker.GetQuorum()
	if ok {
		xlog.Debug(ctx, "Got hb quorum", zap.Any("step", hb.Step), zap.Any("tx_id", hb.TxId))
		return &hb, nil
	}
	return nil, nil
}

func (processor *Processor) waitSyncHbQuorum(ctx context.Context, boundary types.Position) (types.Position, error) {
	// Wait until the current quorum advances beyond the initial-scan boundary.
	for ctx.Err() == nil {
		resHb, err := processor.getHbQuorum(ctx)
		if err != nil {
			errMsg := fmt.Sprintf("Processor.waitSyncHbQuorum")
			return types.Position{}, types.ReturnError(ctx, err, errMsg)
		}
		if resHb != nil && boundary.LessThan(*resHb) {
			return *resHb, nil
		}
		//TODO: Wait any hb instead of sleep here
		time.Sleep(1 * time.Millisecond)
	}
	return types.Position{}, ctx.Err()
}

func (processor *Processor) getSyncHbQuorum(ctx context.Context) (*types.Position, error) {
	// Get quorum after that initial scan will be finished and database will be consistent.
	// This quorum is the first larger quorum than the max hb timestamp in the first quorum obtained in initial scan stage.
	err := processor.doAvailableEvents(ctx, 1000)
	if err != nil {
		errMsg := fmt.Sprintf("Processor.getSyncHbQuorum")
		return nil, types.ReturnError(ctx, err, errMsg)
	}
	maxHb, ready := processor.hbTracker.GetMaxPosition()
	if !ready {
		return nil, nil
	}
	hb, err := processor.waitSyncHbQuorum(ctx, maxHb)
	if err != nil {
		errMsg := fmt.Sprintf("Processor.getSyncHbQuorum")
		return nil, types.ReturnError(ctx, err, errMsg)
	}
	return &hb, nil
}

func (processor *Processor) DoInitialScan(ctx context.Context, dstTables []*dst_table.DstTable,
	lockExecutor func(fn func(context.Context, table.Session, table.Transaction) error) error) (*ReplicationStats, error) {

	quorumWaitingDuration := time.Now().UnixMilli()
	if processor.initialScanPos == nil {
		// Trying to get a quorum, up to which there will be an initial scan state.
		// This quorum should be greater than the max hb timestamp in the first quorum obtained during the initial scan
		hb, err := processor.getSyncHbQuorum(ctx)
		if err != nil {
			errMsg := fmt.Sprintf("Processor.DoInitialScan")
			return nil, types.ReturnError(ctx, err, errMsg)
		}
		if hb != nil {
			xlog.Debug(ctx, "Got sync hb", zap.Any("step", hb.Step), zap.Any("tx_id", hb.TxId))
		}
		// Save this quorum if it is existed
		processor.initialScanPos = hb
	}
	quorumWaitingDuration = time.Now().UnixMilli() - quorumWaitingDuration

	maxCount := 1000
	var txs []types.TxData
	if processor.initialScanPos != nil {
		// We should push transactions smaller than initialScanPos timestamp and no more than maxCount transactions
		xlog.Debug(ctx, "Trying to pop tx until",
			zap.Any("step", processor.initialScanPos.Step),
			zap.Any("tx_id", processor.initialScanPos.TxId),
			zap.Any("max_count", maxCount))
		txs = processor.txQueue.PopTxsByCountAndPosition(*processor.initialScanPos, maxCount)
	} else {
		// We can push no more than maxCount transactions
		xlog.Debug(ctx, "Trying to pop tx until", zap.Any("max_count", maxCount))
		txs = processor.txQueue.PopTxsByCount(maxCount)
	}

	// If it is the last iteration we need to save quorum and switch to RUN stage mode.
	// Otherwise, it is only necessary to push the transactions and commit them to the topic.
	lastInitialScanIt := processor.initialScanPos != nil && len(txs) < maxCount

	var heartbeats []types.HbData
	if lastInitialScanIt {
		heartbeats = processor.hbTracker.TakeHBsAt(*processor.initialScanPos)
	}
	for _, data := range txs {
		xlog.Debug(ctx, "Parsed tx data",
			zap.Any("column_values", data.ColumnValues),
			zap.String("operation_type", data.OperationType.String()),
			zap.Any("key", data.KeyValues),
			zap.Uint64("step", data.Step),
			zap.Uint64("tx_id", data.TxId),
			zap.Uint32("tableId:", data.TableId))
	}

	query, requestStats, err := processor.assignTxsToDstTables(ctx, txs, dstTables)
	if err != nil {
		return nil, err
	}
	commitDuration := time.Now().UnixMilli()

	if lastInitialScanIt {
		err := lockExecutor(func(ctx context.Context, ts table.Session, txr table.Transaction) error {
			return processor.PushAsSingleTx(ctx, query, txr, *processor.initialScanPos, STAGE_RUN)
		})
		commitDuration = time.Now().UnixMilli() - commitDuration
		if err != nil {
			return nil, fmt.Errorf("%w; Unable to push tx with state", err)
		}

		processor.lastPosition.Store(*processor.initialScanPos)
		processor.stage = STAGE_RUN
	} else if len(txs) != 0 {
		err := lockExecutor(func(ctx context.Context, ts table.Session, txr table.Transaction) error {
			return processor.PushTxs(ctx, query, txr)
		})
		commitDuration = time.Now().UnixMilli() - commitDuration
		if err != nil {
			return nil, fmt.Errorf("%w; Unable to push tx", err)
		}
	}

	if processor.commitOffsetMode {
		for i := 0; i < len(txs); i++ {
			processor.markOffsetProcessed(txs[i].TableId, *txs[i].TopicOffset)
		}
	} else {
		for i := 0; i < len(txs); i++ {
			err := txs[i].CommitTopic()
			if err != nil {
				errMsg := fmt.Sprintf("DoInitialScan: Unable to commit topic fot dataTx")
				return nil, types.ReturnError(ctx, err, errMsg)
			}
		}
	}

	if lastInitialScanIt {
		for _, hb := range heartbeats {
			xlog.Debug(ctx, "complete heartbeat topic offset",
				zap.Uint32("reader_id", hb.StreamId.ReaderId),
				zap.Int64("partition_id", hb.StreamId.PartitionId),
				zap.Uint64("step", hb.Step),
				zap.Uint64("tx_id", hb.TxId))
			err := processor.completeHb(hb)

			if err != nil {
				errMsg := fmt.Sprintf("DoInitialScan: unable to complete heartbeat topic offset for reader %d, partition %d",
					hb.StreamId.ReaderId, hb.StreamId.PartitionId)
				return nil, types.ReturnError(ctx, err, errMsg)
			}
		}
	}

	if processor.commitOffsetMode && (lastInitialScanIt || len(txs) != 0) {
		processor.scheduleOffsetCommits(ctx)
	}

	return &ReplicationStats{requestStats.ModificationsCount,
		types.Position{0, 0},
		commitDuration,
		requestStats.RequestSize,
		quorumWaitingDuration,
		requestStats.PerTableStats}, nil
}

func (processor *Processor) FormatTx(ctx context.Context) (*TxBatch, int64, error) {
	quorumWaitingDuration := time.Now().UnixMilli()
	hb, err := processor.readUntilAnyQuorum(ctx)
	quorumWaitingDuration = time.Now().UnixMilli() - quorumWaitingDuration
	if err != nil {
		errMsg := fmt.Sprintf("processor.waitFormatTx")
		return nil, 0, types.ReturnError(ctx, err, errMsg)
	}

	// Here we have heartbeat and filled TxQueue - ready to format TX
	xlog.Debug(ctx, "Trying to pop tx until", zap.Any("step", hb.Step), zap.Any("tx_id", hb.TxId))
	txs := processor.txQueue.PopTxsByPosition(hb)
	heartbeats := processor.hbTracker.TakeHBsAt(hb)
	for _, data := range txs {
		xlog.Debug(ctx, "Parsed tx data",
			zap.Any("column_values", data.ColumnValues),
			zap.String("operation_type", data.OperationType.String()),
			zap.Any("key", data.KeyValues),
			zap.Uint64("step", data.Step),
			zap.Uint64("tx_id", data.TxId),
			zap.Uint32("tableId:", data.TableId))
	}
	return &TxBatch{TxData: txs, Position: hb, HBs: heartbeats}, quorumWaitingDuration, nil
}

// DoInitialScanStreaming reads through the entire scan, flushing full batches
// while seeking synchronization.
func (processor *Processor) DoInitialScanStreaming(
	ctx context.Context,
	dstTables []*dst_table.DstTable,
	lockExecutor func(fn func(context.Context, table.Session, table.Transaction) error) error,
) (*ReplicationStats, error) {
	const batchSize = 1000
	scanStarted := time.Now()
	committedBatches := 0
	xlog.Info(ctx, "Initial scan: reading until every partition has a heartbeat", zap.String("instance_id", processor.instanceId))
	txs := make([]types.TxData, 0, batchSize)
	stats := &ReplicationStats{PerTableStats: make([]PerTableStats, len(dstTables))}
	var syncPosition types.Position
	var commitDuration, quorumWaitingDuration time.Duration

	pushTxs := func() error {
		if len(txs) == 0 {
			return nil
		}
		query, requestStats, err := processor.assignTxsToDstTables(ctx, txs, dstTables)
		if err != nil {
			return err
		}
		started := time.Now()
		err = lockExecutor(func(ctx context.Context, ts table.Session, txr table.Transaction) error {
			return processor.PushTxs(ctx, query, txr)
		})
		if err != nil {
			return err
		}
		commitDuration += time.Since(started)
		stats.ModificationsCount += requestStats.ModificationsCount
		stats.RequestSize += requestStats.RequestSize
		for i, tableStats := range requestStats.PerTableStats {
			stats.PerTableStats[i].ModificationsCount += tableStats.ModificationsCount
		}
		for _, tx := range txs {
			if err := processor.completeTx(tx); err != nil {
				return err
			}
		}
		if processor.commitOffsetMode {
			processor.scheduleOffsetCommits(ctx)
		}
		clear(txs)
		txs = txs[:0]
		return nil
	}
	addTx := func(tx types.TxData) error {
		txs = append(txs, tx)
		if len(txs) == batchSize {
			return pushTxs()
		}
		return nil
	}

	// Phase 1: Write incoming transactions until every partition has a heartbeat.
	var firstMaxHB types.Position
	for {
		started := time.Now()
		if err := processor.doEvent(ctx); err != nil {
			return nil, err
		}
		quorumWaitingDuration += time.Since(started)
		for processor.txQueue.Get() != nil {
			if err := addTx(processor.txQueue.Pop()); err != nil {
				return nil, err
			}
		}
		maxHB, ready := processor.hbTracker.GetMaxPosition()
		if ready {
			firstMaxHB = maxHB
			xlog.Info(ctx, "Initial scan: first heartbeat set received; seeking synchronization",
				zap.String("instance_id", processor.instanceId), zap.Any("boundary", firstMaxHB))
			break
		}
	}

	// Phase 2: Flush through the fixed boundary while seeking a quorum beyond it.
	// (!) Transactions above firstMaxHB remain buffered until synchronization.
	for {
		started := time.Now()
		if err := processor.doEvent(ctx); err != nil {
			return nil, err
		}
		quorumWaitingDuration += time.Since(started)
		for tx := processor.txQueue.Get(); tx != nil; tx = processor.txQueue.Get() {
			if firstMaxHB.LessThan(types.Position{Step: tx.Step, TxId: tx.TxId}) {
				break
			}
			if err := addTx(processor.txQueue.Pop()); err != nil {
				return nil, err
			}
		}
		quorum, ready := processor.hbTracker.GetQuorum()
		if ready && firstMaxHB.LessThan(quorum) {
			syncPosition = quorum
			xlog.Info(ctx, "Initial scan: synchronization reached; draining remaining changes",
				zap.String("instance_id", processor.instanceId), zap.Any("position", syncPosition))
			break
		}
	}

	// Phase 3: Drain strictly before the synchronized position without reading ahead.
	for tx := processor.txQueue.Get(); tx != nil; tx = processor.txQueue.Get() {
		if !(types.Position{Step: tx.Step, TxId: tx.TxId}.LessThan(syncPosition)) {
			break
		}
		if err := addTx(processor.txQueue.Pop()); err != nil {
			return nil, err
		}
	}

	if err := pushTxs(); err != nil {
		return nil, err
	}
	xlog.Info(ctx, "Initial scan: changes written; saving RUN checkpoint",
		zap.String("instance_id", processor.instanceId), zap.Any("position", syncPosition))

	// All data is written. Finalization only persists the checkpoint and RUN.
	started := time.Now()
	if err := lockExecutor(func(ctx context.Context, ts table.Session, txr table.Transaction) error {
		return processor.PushAsSingleTx(ctx, dst_table.PushQuery{}, txr, syncPosition, STAGE_RUN)
	}); err != nil {
		return nil, err
	}
	commitDuration += time.Since(started)
	processor.lastPosition.Store(syncPosition)
	processor.stage = STAGE_RUN
	stats.LastHeartBeat = syncPosition
	for _, hb := range processor.hbTracker.TakeHBsAt(syncPosition) {
		if err := processor.completeHb(hb); err != nil {
			return nil, err
		}
	}
	if processor.commitOffsetMode {
		processor.scheduleOffsetCommits(ctx)
	}
	xlog.Info(ctx, "Initial scan completed; entering RUN",
		zap.String("instance_id", processor.instanceId), zap.Any("position", syncPosition),
		zap.Int("committed_batches", committedBatches), zap.Int("modifications", stats.ModificationsCount),
		zap.Duration("elapsed", time.Since(scanStarted)))
	stats.CommitDurationMs = commitDuration.Milliseconds()
	stats.QuorumWaitingDurationMs = quorumWaitingDuration.Milliseconds()
	return stats, nil
}

func replicationExecuteError(query string, err error) error {
	const limit = 4 * 1024
	if len(query) > limit {
		return fmt.Errorf("%w; yql=%q [truncated from %d bytes]",
			err, strings.ToValidUTF8(query[:limit], ""), len(query))
	}
	return fmt.Errorf("%w; yql=%q", err, query)
}

func (processor *Processor) PushAsSingleTx(ctx context.Context, data dst_table.PushQuery, tx table.Transaction, position types.Position, stage string) error {
	stateParam := table.NewQueryParameters(
		table.ValueParam("stage", ydbTypes.UTF8Value(stage)),
		table.ValueParam("$instanceId", ydbTypes.UTF8Value(processor.instanceId)),
		table.ValueParam("$stateStepId", ydbTypes.Uint64Value(position.Step)),
		table.ValueParam("$stateTxId", ydbTypes.Uint64Value(position.TxId)),
	)
	param := append(data.Parameters, *stateParam...)

	ctxWithTimeout, cancel := context.WithTimeout(ctx, processor.ydbRequestTimeout)
	defer cancel()
	query := data.Query + processor.stateStoreQuery
	_, err := tx.Execute(ctxWithTimeout, query, &param)
	if err != nil {
		return replicationExecuteError(query, client.HandleRequestError(ctxWithTimeout, err))
	}
	_, err = tx.CommitTx(ctxWithTimeout)
	return client.HandleRequestError(ctxWithTimeout, err)
}

func (processor *Processor) PushTxs(ctx context.Context, data dst_table.PushQuery, tx table.Transaction) error {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, processor.ydbRequestTimeout)
	defer cancel()
	_, err := tx.Execute(ctxWithTimeout, data.Query, &data.Parameters)
	if err != nil {
		return replicationExecuteError(data.Query, client.HandleRequestError(ctxWithTimeout, err))
	}
	_, err = tx.CommitTx(ctxWithTimeout)
	return client.HandleRequestError(ctxWithTimeout, err)
}

func (processor *Processor) IsLegacyInitialScan() bool {
	return processor.stage == STAGE_INITIAL_SCAN && processor.legacyInitialScan
}

func (processor *Processor) DoReplication(ctx context.Context, dstTables []*dst_table.DstTable,
	lockExecutor func(fn func(context.Context, table.Session, table.Transaction) error) error) (*ReplicationStats, error) {
	if processor.stage == STAGE_INITIAL_SCAN {
		if processor.legacyInitialScan {
			return processor.DoInitialScan(ctx, dstTables, lockExecutor)
		}
		return processor.DoInitialScanStreaming(ctx, dstTables, lockExecutor)
	}

	batch, quorumWaitingDuration, err := processor.FormatTx(ctx)
	if err != nil {
		errMsg := fmt.Sprintf("processor.DoReplication")
		return nil, types.ReturnError(ctx, err, errMsg)
	}

	query, requestStats, err := processor.assignTxsToDstTables(ctx, batch.TxData, dstTables)
	if err != nil {
		return nil, err
	}

	commitDuration := time.Now().UnixMilli()

	err = lockExecutor(func(ctx context.Context, ts table.Session, txr table.Transaction) error {
		return processor.PushAsSingleTx(ctx, query, txr, batch.Position, STAGE_RUN)
	})

	commitDuration = time.Now().UnixMilli() - commitDuration

	if err != nil {
		return nil, fmt.Errorf("%w; Unable to push tx", err)
	}

	processor.lastPosition.Store(batch.Position)

	if processor.commitOffsetMode {
		for i := 0; i < len(batch.TxData); i++ {
			processor.markOffsetProcessed(batch.TxData[i].TableId, *batch.TxData[i].TopicOffset)
		}
	} else {
		for i := 0; i < len(batch.TxData); i++ {
			err := batch.TxData[i].CommitTopic()
			if err != nil {
				errMsg := fmt.Sprintf("DoReplication: Unable to commit topic fot dataTx")
				return nil, types.ReturnError(ctx, err, errMsg)
			}
		}
	}

	for _, hb := range batch.HBs {
		xlog.Debug(ctx, "complete heartbeat topic offset",
			zap.Uint32("reader_id", hb.StreamId.ReaderId),
			zap.Int64("partition_id", hb.StreamId.PartitionId),
			zap.Uint64("step", hb.Step),
			zap.Uint64("tx_id", hb.TxId))
		err = processor.completeHb(hb)
		if err != nil {
			errMsg := fmt.Sprintf("DoReplication: unable to complete heartbeat topic offset for reader %d, partition %d",
				hb.StreamId.ReaderId, hb.StreamId.PartitionId)
			return nil, types.ReturnError(ctx, err, errMsg)
		}
	}
	if processor.commitOffsetMode {
		processor.scheduleOffsetCommits(ctx)
	}
	return &ReplicationStats{requestStats.ModificationsCount,
		batch.Position,
		commitDuration,
		requestStats.RequestSize,
		quorumWaitingDuration,
		requestStats.PerTableStats}, nil
}
