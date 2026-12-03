package dst_table

import (
	"aardappel/internal/types"
	"aardappel/internal/util/xlog"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	ydb_types "github.com/ydb-platform/ydb-go-sdk/v3/table/types"
	"go.uber.org/zap"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yson/yson2json"
	"sort"
	"strings"
)

type UpdatingData struct {
	ColumnValues    map[string]json.RawMessage
	ColumnsString   string
	KeyValues       []json.RawMessage
	KeyValuesString string
}

func (data *UpdatingData) GetSortUpdatingColumns() string {
	sortColumns := make([]string, 0, len(data.ColumnValues))
	for key := range data.ColumnValues {
		sortColumns = append(sortColumns, fmt.Sprintf("`%s`", key))
	}
	sort.Strings(sortColumns)

	result := strings.Join(sortColumns, ", ")

	return result
}

func NewUpdatingData(txData types.TxData, txKey string) *UpdatingData {
	var data UpdatingData
	data.ColumnValues = make(map[string]json.RawMessage, len(txData.ColumnValues))
	for columnName, columnValue := range txData.ColumnValues {
		data.ColumnValues[columnName] = columnValue
	}
	data.KeyValues = txData.KeyValues
	data.KeyValuesString = txKey
	data.ColumnsString = data.GetSortUpdatingColumns()
	return &data
}

func (data *UpdatingData) UpdateColumns(txData types.TxData, txKey string) {
	for columnName, columnValue := range txData.ColumnValues {
		data.ColumnValues[columnName] = columnValue
	}
	data.KeyValues = txData.KeyValues
	data.KeyValuesString = txKey
	data.ColumnsString = data.GetSortUpdatingColumns()
}

type ByColumns []UpdatingData

func (v ByColumns) Len() int {
	return len(v)
}

func (v ByColumns) Swap(i, j int) {
	v[i], v[j] = v[j], v[i]
}

func (v ByColumns) Less(i, j int) bool {
	return (v[i].ColumnsString < v[j].ColumnsString) ||
		(v[i].ColumnsString == v[j].ColumnsString && v[i].KeyValuesString < v[j].KeyValuesString)
}

type ByKeys []UpdatingData

func (v ByKeys) Len() int {
	return len(v)
}

func (v ByKeys) Swap(i, j int) {
	v[i], v[j] = v[j], v[i]
}

func (v ByKeys) Less(i, j int) bool {
	return v[i].KeyValuesString < v[j].KeyValuesString
}

func groupByColumns(data []UpdatingData) [][]UpdatingData {
	var result [][]UpdatingData
	if len(data) == 0 {
		return result
	}

	currentColumns := data[0].ColumnsString
	var group []UpdatingData

	for _, tx := range data {
		if tx.ColumnsString != currentColumns {
			result = append(result, group)
			group = []UpdatingData{}
			currentColumns = tx.ColumnsString
		}
		group = append(group, tx)
	}
	result = append(result, group)

	return result
}

type QueryStatement struct {
	Statement string
	Params    []table.ParameterOption
}

func NewQueryStatement() *QueryStatement {
	return &QueryStatement{
		Statement: "",
		Params:    make([]table.ParameterOption, 0),
	}
}

func decodeCDCValue[T any](raw json.RawMessage, columnType ydb_types.Type, makeValue func(T) ydb_types.Value) (ydb_types.Value, error) {
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, fmt.Errorf("ConvertToYDBValue: unmarshal value for YDB type %s: %w", columnType, err)
	}
	return makeValue(value), nil
}

func decodeCDCDecimal(raw json.RawMessage, columnType ydb_types.Type, decimal *Ydb.DecimalType) (ydb_types.Value, error) {
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		text = string(raw)
	}
	value, err := ydb_types.DecimalValueFromString(text, decimal.GetPrecision(), decimal.GetScale())
	if err != nil {
		return nil, fmt.Errorf("ConvertToYDBValue: decimal from string %q: %w", text, err)
	}
	return value, nil
}

// The JSON changefeed can lose YSON attributes and numeric types, so the
// destination value may differ from the source.
func decodeCDCYSON(raw json.RawMessage) (ydb_types.Value, error) {
	value, err := yson.Marshal(yson2json.RawMessage{JSON: raw, UseInt64: true, UseUint64: true})
	if err != nil {
		return nil, fmt.Errorf("ConvertToYDBValue: unmurshal to yson value: %w", err)
	}
	return ydb_types.YSONValueFromBytes(value), nil
}

// json.Marshal can change formatting and escape HTML characters, so source
// and destination may store different bytes for the same JSON value.
func decodeCDCJSON(raw json.RawMessage) (ydb_types.Value, error) {
	value, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("ConvertToYDBValue: marshal to json value: %w", err)
	}
	return ydb_types.JSONValueFromBytes(value), nil
}

func ConvertToYDBValue(v json.RawMessage, t ydb_types.Type) (ydb_types.Value, error) {
	if isOptional, innerType := ydb_types.IsOptional(t); isOptional {
		if string(v) == "null" {
			return ydb_types.NullValue(innerType), nil
		}

		v, err := ConvertToYDBValue(v, innerType)
		if err != nil {
			return nil, fmt.Errorf("ConvertToYDBValue: error get optional value with inner type: %w", err)
		}
		return ydb_types.OptionalValue(v), nil
	}

	// Decimal is a parametrized type (Decimal(precision, scale)), so it never
	// matches a constant case in the switch below. Read precision/scale from the
	// YDB type descriptor, the same source the SDK uses internally. The
	// changefeed emits the value as a JSON string to keep full precision (a bare
	// JSON number is float64 and would round Decimal(22,9)); tolerate a bare
	// number regardless.
	if dec := t.ToYDB().GetDecimalType(); dec != nil {
		return decodeCDCDecimal(v, t, dec)
	}

	switch t {
	case ydb_types.TypeBool:
		return decodeCDCValue(v, t, ydb_types.BoolValue)
	case ydb_types.TypeInt8:
		return decodeCDCValue(v, t, ydb_types.Int8Value)
	case ydb_types.TypeInt16:
		return decodeCDCValue(v, t, ydb_types.Int16Value)
	case ydb_types.TypeInt32:
		return decodeCDCValue(v, t, ydb_types.Int32Value)
	case ydb_types.TypeInt64:
		return decodeCDCValue(v, t, ydb_types.Int64Value)
	case ydb_types.TypeUint8:
		return decodeCDCValue(v, t, ydb_types.Uint8Value)
	case ydb_types.TypeUint16:
		return decodeCDCValue(v, t, ydb_types.Uint16Value)
	case ydb_types.TypeUint32:
		return decodeCDCValue(v, t, ydb_types.Uint32Value)
	case ydb_types.TypeUint64:
		return decodeCDCValue(v, t, ydb_types.Uint64Value)
	case ydb_types.TypeFloat:
		return decodeCDCValue(v, t, ydb_types.FloatValue)
	case ydb_types.TypeDouble:
		return decodeCDCValue(v, t, ydb_types.DoubleValue)
	case ydb_types.TypeDate:
		return decodeCDCValue(v, t, ydb_types.DateValueFromTime)
	case ydb_types.TypeDatetime:
		return decodeCDCValue(v, t, ydb_types.DatetimeValueFromTime)
	case ydb_types.TypeDatetime64:
		return decodeCDCValue(v, t, ydb_types.Datetime64Value)
	case ydb_types.TypeTimestamp64:
		return decodeCDCValue(v, t, ydb_types.Timestamp64Value)
	case ydb_types.TypeTimestamp:
		return decodeCDCValue(v, t, ydb_types.TimestampValueFromTime)
	case ydb_types.TypeInterval:
		return decodeCDCValue(v, t, ydb_types.IntervalValueFromMicroseconds)
	case ydb_types.TypeTzDate:
		return decodeCDCValue(v, t, ydb_types.TzDateValue)
	case ydb_types.TypeTzDatetime:
		return decodeCDCValue(v, t, ydb_types.TzDatetimeValue)
	case ydb_types.TypeTzTimestamp:
		return decodeCDCValue(v, t, ydb_types.TzTimestampValue)
	case ydb_types.TypeString:
		return decodeCDCValue(v, t, ydb_types.BytesValue)
	case ydb_types.TypeUTF8:
		return decodeCDCValue(v, t, ydb_types.UTF8Value)
	case ydb_types.TypeYSON:
		return decodeCDCYSON(v)
	case ydb_types.TypeJSON:
		return decodeCDCJSON(v)
	case ydb_types.TypeJSONDocument:
		return ydb_types.JSONDocumentValueFromBytes(v), nil
	case ydb_types.TypeDyNumber:
		return decodeCDCValue(v, t, ydb_types.DyNumberValue)
	case ydb_types.TypeUUID:
		return decodeCDCValue(v, t, ydb_types.UuidValue)

	// The SDK exposes constructors for Date32 and Interval64 but no type constants.
	case ydb_types.Date32Value(0).Type():
		return decodeCDCValue(v, t, ydb_types.Date32Value)
	case ydb_types.Interval64ValueFromNanoseconds(0).Type():
		// Despite its name, this SDK constructor writes the raw microsecond count unchanged.
		return decodeCDCValue(v, t, ydb_types.Interval64ValueFromNanoseconds)
	}
	return nil, fmt.Errorf("ConvertToYDBValue: unsupported type: %v", t)
}

func CheckPrimaryKeySize(tablePk []string, updatePk []json.RawMessage) error {
	if len(tablePk) != len(updatePk) {
		return fmt.Errorf("CheckPrimaryKeySize: len of primary key is not equal to len of values")
	}
	return nil
}

var errUnknownColumn = errors.New("unknown dst table column")

func GenListParam(ctx context.Context, tableMetaInfo TableMetaInfo, txsData []UpdatingData) (ydb_types.Value, error) {
	values := make([]ydb_types.Value, 0, len(txsData))
	for row, txData := range txsData {
		err := CheckPrimaryKeySize(tableMetaInfo.PrimaryKey, txData.KeyValues)
		if err != nil {
			xlog.Error(ctx, "Len of primary key is not equal to len of values",
				zap.Int("len of primary keys", len(tableMetaInfo.PrimaryKey)),
				zap.Int("len of values", len(txData.KeyValues)))
			return nil, fmt.Errorf("GenListParam: %w", err)
		}
		ydbColumns := make([]ydb_types.StructValueOption, 0, len(txData.KeyValues)+len(txData.ColumnValues))
		for i := 0; i < len(txData.KeyValues); i++ {
			columnName := tableMetaInfo.PrimaryKey[i]
			value, err := ConvertToYDBValue(txData.KeyValues[i], tableMetaInfo.Columns[columnName].Type)
			if err != nil {
				xlog.Error(ctx, "Can't get ydb value for column", zap.String("column", columnName), zap.Int("row", row))
				return nil, fmt.Errorf("GenListParam for column %s row %d : %w", columnName, row, err)
			}
			ydbColumns = append(ydbColumns, ydb_types.StructFieldValue(columnName, value))
		}
		for columnName, columnValue := range txData.ColumnValues {
			_, columnExist := tableMetaInfo.Columns[columnName]
			if !columnExist {
				return nil, fmt.Errorf("%w: %s", errUnknownColumn, columnName)
			}
			value, err := ConvertToYDBValue(columnValue, tableMetaInfo.Columns[columnName].Type)
			if err != nil {
				xlog.Error(ctx, "Can't get ydb value for column", zap.String("column", columnName), zap.Int("row", row))
				return nil, fmt.Errorf("GenListParam for column %s row %d : %w", columnName, row, err)
			}
			ydbColumns = append(ydbColumns, ydb_types.StructFieldValue(columnName, value))
		}

		values = append(values, ydb_types.StructValue(ydbColumns...))
	}

	xlog.Debug(ctx, "Gen param for statement", zap.Int("rows_count", len(txsData)), zap.Int("param_list_size", len(values)))
	return ydb_types.ListValue(values...), nil
}

func GenQueryFromUpdateTx(ctx context.Context, tableMetaInfo TableMetaInfo, txData []UpdatingData, localStatementNum int, globalStatementNum int) (QueryStatement, error) {
	result := NewQueryStatement()
	pName := "$p_" + string(fmt.Sprint(globalStatementNum)) + "_" + string(fmt.Sprint(localStatementNum))

	quotedKeys := make([]string, len(tableMetaInfo.PrimaryKey))
	for i, key := range tableMetaInfo.PrimaryKey {
		quotedKeys[i] = fmt.Sprintf("`%s`", key)
	}
	allColumns := strings.Join(quotedKeys, ", ")

	if len(txData[0].ColumnValues) > 0 {
		allColumns += ", " + txData[0].ColumnsString
	}
	result.Statement = "UPSERT INTO `" + tableMetaInfo.Name + "` (" + allColumns + ") SELECT " + allColumns + " FROM AS_TABLE(" + pName + ");\n"
	param, err := GenListParam(ctx, tableMetaInfo, txData)
	if err != nil {
		xlog.Error(ctx, "Unable to gen list param", zap.Error(err))
		return QueryStatement{}, fmt.Errorf("GenQueryFromUpdateTx: %w", err)
	}
	result.Params = []table.ParameterOption{table.ValueParam(pName, param)}
	return *result, nil
}

func GenQueryFromEraseTx(ctx context.Context, tableMetaInfo TableMetaInfo, txData []UpdatingData, localStatementNum int, globalStatementNum int) (QueryStatement, error) {
	result := NewQueryStatement()
	pName := "$p_" + string(fmt.Sprint(globalStatementNum)) + "_" + string(fmt.Sprint(localStatementNum))
	result.Statement = "DELETE FROM `" + tableMetaInfo.Name + "` ON SELECT * FROM AS_TABLE(" + pName + ");\n"
	param, err := GenListParam(ctx, tableMetaInfo, txData)
	if err != nil {
		xlog.Error(ctx, "Unable to gen list param", zap.Error(err))
		return QueryStatement{}, fmt.Errorf("GenQueryFromEraseTx: %w", err)
	}
	result.Params = []table.ParameterOption{table.ValueParam(pName, param)}
	return *result, nil
}

func GenQueryByTxsType(ctx context.Context, tableMetaInfo TableMetaInfo, txData []types.TxData, globalStatementNum int) (QueryStatement, error) {
	if len(txData) == 0 {
		xlog.Debug(ctx, "List of txs to generate query is empty")
		return QueryStatement{}, nil
	}

	upsertResult := make(map[string]*UpdatingData)
	deleteResult := make(map[string]*UpdatingData)

	serializeKey := func(key []json.RawMessage) (string, error) {
		data, err := json.Marshal(key)
		if err != nil {
			return "", err
		}
		return string(data), nil
	}

	for i := range txData {
		txKey, err := serializeKey(txData[i].KeyValues)
		if err != nil {
			xlog.Error(ctx, "error to serialize key values in tx", zap.Error(err))
			return QueryStatement{}, fmt.Errorf("GenQueryByTxsType: %w", err)
		}

		if txData[i].IsUpdateOperation() {
			_, deleteExist := deleteResult[txKey]
			if deleteExist {
				delete(deleteResult, txKey)
			}
			if data, upsertExist := upsertResult[txKey]; upsertExist {
				data.UpdateColumns(txData[i], txKey)
			} else {
				upsertResult[txKey] = NewUpdatingData(txData[i], txKey)
			}
			continue
		}
		if txData[i].IsEraseOperation() {
			_, upsertExist := upsertResult[txKey]
			if upsertExist {
				delete(upsertResult, txKey)
			}
			if data, deleteExist := deleteResult[txKey]; deleteExist {
				data.UpdateColumns(txData[i], txKey)
			} else {
				deleteResult[txKey] = NewUpdatingData(txData[i], txKey)
			}
			continue
		}
		return QueryStatement{}, fmt.Errorf("GenQuery: unknown tx operation type")
	}

	upsertResultList := make([]UpdatingData, 0, len(upsertResult))
	deleteResultList := make([]UpdatingData, 0, len(deleteResult))
	for _, data := range upsertResult {
		upsertResultList = append(upsertResultList, *data)
	}
	for _, data := range deleteResult {
		deleteResultList = append(deleteResultList, *data)
	}
	sort.Sort(ByColumns(upsertResultList))
	sort.Sort(ByKeys(deleteResultList))

	upsertResults := groupByColumns(upsertResultList)

	result := NewQueryStatement()
	localStatementNum := 0

	if len(upsertResultList) > 0 {
		for i := range upsertResults {
			upsertTxQuery, err := GenQueryFromUpdateTx(ctx, tableMetaInfo, upsertResults[i], localStatementNum, globalStatementNum)
			if err != nil {
				xlog.Error(ctx, "error in gen query for upsert txs", zap.Error(err))
				return QueryStatement{}, fmt.Errorf("GenQueryByTxsType: %w", err)
			}
			result.Statement += upsertTxQuery.Statement
			result.Params = append(result.Params, upsertTxQuery.Params...)
			localStatementNum++
		}
	}

	if len(deleteResultList) > 0 {
		deleteTxQuery, err := GenQueryFromEraseTx(ctx, tableMetaInfo, deleteResultList, localStatementNum, globalStatementNum)
		if err != nil {
			xlog.Error(ctx, "error in gen query for erase txs", zap.Error(err))
			return QueryStatement{}, fmt.Errorf("GenQueryByTxsType: %w", err)
		}
		result.Statement += deleteTxQuery.Statement
		result.Params = append(result.Params, deleteTxQuery.Params...)
		localStatementNum++
	}

	return *result, nil
}

func GenQuery(ctx context.Context, tableMetaInfo TableMetaInfo, txData []types.TxData, globalStatementNum int) (PushQuery, error) {
	var result PushQuery
	txQuery, err := GenQueryByTxsType(ctx, tableMetaInfo, txData, globalStatementNum)
	if err != nil {
		xlog.Error(ctx, "error in gen query for all txs", zap.Error(err))
		return PushQuery{}, fmt.Errorf("GenQuery: %w", err)
	}
	result.Query = txQuery.Statement
	result.Parameters = *table.NewQueryParameters(txQuery.Params...)
	result.ModificationsCount = len(txData)
	xlog.Debug(ctx, "Gen multi query", zap.String("query", result.Query), zap.String("params", result.Parameters.String()))
	return result, nil
}
