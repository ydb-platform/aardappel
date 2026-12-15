package dst_table

import (
	"aardappel/internal/types"
	"encoding/json"
	"errors"
	"fmt"
)

func PrepareBatch(txData []types.TxData, metaInfo TableMetaInfo, rules TransformRules) (updates, deletes []UpdatingData, err error) {
	if len(txData) == 0 {
		return nil, nil, nil
	}

	upserts, erases, err := aggregateByKey(txData, rules)
	if err != nil {
		return nil, nil, err
	}
	updates, err = applyTransformRules(upserts, metaInfo, rules)
	if err != nil {
		return nil, nil, err
	}
	deletes, err = applyTransformRules(erases, metaInfo, rules)
	if err != nil {
		return nil, nil, err
	}
	return updates, deletes, nil
}

func aggregateByKey(txData []types.TxData, rules TransformRules) (upserts, erases map[string]*UpdatingData, err error) {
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
			return nil, nil, fmt.Errorf("PrepareBatch: %w", err)
		}

		if txData[i].IsUpdateOperation() {
			for column := range rules.pkConstants {
				if _, ok := txData[i].ColumnValues[column]; ok {
					return nil, nil, fmt.Errorf("column %q is present in both CDC update and destination primary key constants", column)
				}
			}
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
		return nil, nil, fmt.Errorf("PrepareBatch: unknown tx operation type")
	}
	return upsertResult, deleteResult, nil
}

func applyTransformRules(rows map[string]*UpdatingData, metaInfo TableMetaInfo, rules TransformRules) ([]UpdatingData, error) {
	result := make([]UpdatingData, 0, len(rows))
	for _, data := range rows {
		if err := applyPKConstants(data, metaInfo, rules.pkConstants); err != nil {
			return nil, err
		}
		if len(data.ColumnValues) > 0 {
			data.ColumnsString = data.GetSortUpdatingColumns()
		}
		result = append(result, *data)
	}
	return result, nil
}

func applyPKConstants(data *UpdatingData, metaInfo TableMetaInfo, pkConstants map[string]json.RawMessage) error {
	if len(pkConstants) == 0 {
		return nil
	}
	if len(data.KeyValues)+len(pkConstants) != len(metaInfo.PrimaryKey) {
		return errors.New("invalid CDC key size")
	}

	dstKey := make([]json.RawMessage, len(metaInfo.PrimaryKey))
	srcIndex := 0
	for i, column := range metaInfo.PrimaryKey {
		if value, ok := pkConstants[column]; ok {
			dstKey[i] = value
		} else {
			dstKey[i] = data.KeyValues[srcIndex]
			srcIndex++
		}
	}
	serializedKey, err := json.Marshal(dstKey)
	if err != nil {
		return fmt.Errorf("serialize destination key: %w", err)
	}
	data.KeyValues = dstKey
	data.KeyValuesString = string(serializedKey)
	return nil
}
