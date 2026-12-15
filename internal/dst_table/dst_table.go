package dst_table

import (
	"aardappel/internal/config"
	"aardappel/internal/types"
	"aardappel/internal/util/xlog"
	client "aardappel/internal/util/ydb"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/options"
	ydb_types "github.com/ydb-platform/ydb-go-sdk/v3/table/types"
	"go.uber.org/zap"
	"slices"
)

type PushQuery struct {
	Query      string
	Parameters table.QueryParameters
}

type TableMetaInfo struct {
	PrimaryKey []string
	Columns    map[string]options.Column
	Name       string
}

func NewTableMetaInfo() *TableMetaInfo {
	return &TableMetaInfo{PrimaryKey: make([]string, 0), Columns: make(map[string]options.Column)}
}

type TransformRules struct {
	pkConstants map[string]json.RawMessage
}

type DstTable struct {
	client         *client.TableClient
	tablePath      string
	tableInfo      TableMetaInfo
	columnRules    map[string]config.ColumnRule
	transformRules TransformRules
	MonTag         string
}

func (d *DstTable) GetTablePath() string {
	return d.tablePath
}

func NewDstTable(client *client.TableClient, tablePath string, monTag string, columnRules map[string]config.ColumnRule) *DstTable {
	var dstTable DstTable
	dstTable.client = client
	dstTable.tablePath = tablePath
	dstTable.MonTag = monTag
	dstTable.columnRules = columnRules
	return &dstTable
}

func DescribeTable(ctx context.Context, client *client.TableClient, tablePath string) (*options.Description, error) {
	var desc options.Description
	err := client.Do(ctx, func(ctx context.Context, s table.Session) error {
		var err error
		desc, err = s.DescribeTable(ctx, tablePath)
		return err
	}, table.WithIdempotent())
	if err != nil {
		xlog.Error(ctx, "Unable to describe table", zap.Error(err))
		return nil, fmt.Errorf("DescribeTable: %w", err)
	}
	return &desc, nil
}

func (dstTable *DstTable) describeTable(ctx context.Context) (*options.Description, error) {
	return DescribeTable(ctx, dstTable.client, dstTable.tablePath)
}

func parseColumnRules(metaInfo TableMetaInfo, rules map[string]config.ColumnRule) (TransformRules, error) {
	pkConstants := make(map[string]json.RawMessage)
	for column, rule := range rules {
		if !slices.Contains(metaInfo.PrimaryKey, column) {
			return TransformRules{}, fmt.Errorf("dst_column_rules: column %q must be part of the destination primary key", column)
		}
		columnType := metaInfo.Columns[column].Type
		_, innerType := ydb_types.IsOptional(columnType)
		if s, ok := rule.Const.(string); ok && (columnType == ydb_types.TypeString || innerType == ydb_types.TypeString) {
			// CDC encodes YDB String values as Base64. Use []byte so json.Marshal
			// produces the same format from plain YAML text.
			rule.Const = []byte(s)
		}
		rawValue, err := json.Marshal(rule.Const)
		if err != nil {
			return TransformRules{}, fmt.Errorf("dst_column_rules: invalid const for column %q: encode const: %w", column, err)
		}
		if _, err := ConvertToYDBValue(rawValue, columnType); err != nil {
			return TransformRules{}, fmt.Errorf("dst_column_rules: invalid const for column %q: %w", column, err)
		}
		pkConstants[column] = rawValue
	}
	return TransformRules{pkConstants: pkConstants}, nil
}

func (dstTable *DstTable) Init(ctx context.Context) error {
	desc, err := dstTable.describeTable(ctx)
	if err != nil {
		xlog.Error(ctx, "Unable to init dst table", zap.Error(err), zap.String("path", dstTable.tablePath))
		return fmt.Errorf("Init: %w", err)
	}
	metaInfo := NewTableMetaInfo()
	metaInfo.PrimaryKey = desc.PrimaryKey
	metaInfo.Name = dstTable.tablePath
	for _, column := range desc.Columns {
		metaInfo.Columns[column.Name] = column
		xlog.Debug(ctx, "Column type", zap.String("col_name", column.Name), zap.String("type", column.Type.String()))
	}
	transformRules, err := parseColumnRules(*metaInfo, dstTable.columnRules)
	if err != nil {
		return err
	}
	xlog.Debug(ctx, "Got table meta info", zap.Strings("primary_keys", metaInfo.PrimaryKey), zap.Any("columns", metaInfo.Columns))
	dstTable.tableInfo = *metaInfo
	dstTable.transformRules = transformRules
	return nil
}

func (dstTable *DstTable) GenQuery(ctx context.Context, txData []types.TxData, globalStatementNum int) (PushQuery, error) {
	generate := func() (PushQuery, error) {
		updates, deletes, err := PrepareBatch(txData, dstTable.tableInfo, dstTable.transformRules)
		if err != nil {
			return PushQuery{}, err
		}
		return GenQuery(ctx, dstTable.tableInfo, updates, deletes, globalStatementNum)
	}
	query, err := generate()
	if err != nil {
		xlog.Error(ctx, "Can't gen query", zap.Error(err))
	}
	if errors.Is(err, errUnknownColumn) {
		if refreshErr := dstTable.Init(ctx); refreshErr != nil {
			return PushQuery{}, fmt.Errorf("refresh schema for %s after %v: %w", dstTable.tablePath, err, refreshErr)
		}
		query, err = generate()
	}
	return query, err
}
