package dst_table

import (
	"aardappel/internal/types"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrepareBatchMergesUpdates(t *testing.T) {
	key := []json.RawMessage{json.RawMessage("42")}
	first := map[string]json.RawMessage{"a": json.RawMessage("1"), "b": json.RawMessage("2")}
	second := map[string]json.RawMessage{"b": json.RawMessage("3")}
	txs := []types.TxData{
		{OperationType: types.TxOperationUpdate, KeyValues: key, ColumnValues: first},
		{OperationType: types.TxOperationUpdate, KeyValues: key, ColumnValues: second},
	}
	updates, _, err := PrepareBatch(txs, TableMetaInfo{PrimaryKey: []string{"id"}}, TransformRules{})
	require.NoError(t, err)
	require.Len(t, updates, 1)
	require.Equal(t, map[string]json.RawMessage{"a": first["a"], "b": second["b"]}, updates[0].ColumnValues)
}

func TestPrepareBatchWithDstKeyConstants(t *testing.T) {
	meta := TableMetaInfo{PrimaryKey: []string{"id", "sourceDb", "key2", "tenant"}}
	source, tenant := json.RawMessage(`"region-a"`), json.RawMessage("7")
	rules := TransformRules{pkConstants: map[string]json.RawMessage{"sourceDb": source, "tenant": tenant}}
	id, a, b := json.RawMessage("42"), json.RawMessage(`"a"`), json.RawMessage(`"b"`)
	update := types.TxData{OperationType: types.TxOperationUpdate, KeyValues: []json.RawMessage{id, a}}
	erase := types.TxData{OperationType: types.TxOperationErase, KeyValues: []json.RawMessage{id, b}}
	updates, deletes, err := PrepareBatch([]types.TxData{update, erase}, meta, rules)
	require.NoError(t, err)
	require.Len(t, updates, 1)
	require.Len(t, deletes, 1)
	require.Equal(t, []json.RawMessage{id, source, a, tenant}, updates[0].KeyValues)
	require.Equal(t, []json.RawMessage{id, source, b, tenant}, deletes[0].KeyValues)

	erase.KeyValues = deletes[0].KeyValues
	_, _, err = PrepareBatch([]types.TxData{erase}, meta, rules)
	require.Error(t, err)
	update.ColumnValues = map[string]json.RawMessage{"sourceDb": json.RawMessage(`"region-b"`)}
	_, _, err = PrepareBatch([]types.TxData{update}, meta, rules)
	require.Error(t, err)
}
