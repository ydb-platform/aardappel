package dst_table

import (
	"aardappel/internal/types"
	"encoding/json"
	"fmt"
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
	return &data
}

func (data *UpdatingData) UpdateColumns(txData types.TxData, txKey string) {
	for columnName, columnValue := range txData.ColumnValues {
		data.ColumnValues[columnName] = columnValue
	}
	data.KeyValues = txData.KeyValues
	data.KeyValuesString = txKey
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
