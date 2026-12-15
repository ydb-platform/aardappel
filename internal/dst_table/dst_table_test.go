package dst_table

import (
	"aardappel/internal/config"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseColumnRules(t *testing.T) {
	meta := GetTestTableMetaInfo()
	for _, column := range []string{"missing", "value1", "key1"} {
		_, err := parseColumnRules(meta, map[string]config.ColumnRule{column: {Const: "region-a"}})
		require.Error(t, err, column)
	}

	meta.PrimaryKey = []string{"key2", "value4"}
	for _, column := range meta.PrimaryKey {
		rules, err := parseColumnRules(meta, map[string]config.ColumnRule{column: {Const: "test"}})
		require.NoError(t, err)
		require.JSONEq(t, `"dGVzdA=="`, string(rules.pkConstants[column]), column)
	}
}
