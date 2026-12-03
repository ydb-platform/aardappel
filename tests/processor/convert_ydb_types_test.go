package processor_test

import (
	"context"
	"fmt"
	"path"
	"strings"
	"testing"

	"aardappel/internal/processor"
	"aardappel/tests/common/local_ydb"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/result/indexed"
	ydbtypes "github.com/ydb-platform/ydb-go-sdk/v3/table/types"
)

func TestAllTypesReplication(t *testing.T) {
	localYDB := local_ydb.StartupYdb(t, *local_ydb.NewYdbSettings())
	env := newReplicationTestEnv(t, &localYDB, false, processor.STAGE_RUN)
	database := env.client.GetDriver().Name()
	src := path.Join(database, "src")
	dst := path.Join(database, "dst")
	stream := replicationStream{topic: src + "/changes", consumer: "replication", dstTable: dst, partitions: 1}
	env.streams = []replicationStream{stream}

	columns := []struct{ name, typ, expr string }{
		{"v_bool", "Bool", `true`},
		{"v_int8", "Int8", `Int8("-8")`},
		{"v_int16", "Int16", `Int16("-16")`},
		{"v_int32", "Int32", `-32`},
		{"v_int64", "Int64", `Int64("-9223372036854775808")`},
		{"v_uint8", "Uint8", `Uint8("8")`},
		{"v_uint16", "Uint16", `Uint16("16")`},
		{"v_uint32", "Uint32", `Uint32("32")`},
		{"v_uint64", "Uint64", `Uint64("18446744073709551615")`},
		{"v_float", "Float", `Float("1.25")`},
		{"v_double", "Double", `Double("-1.125")`},
		{"v_string", "String", `"a\x00\xff"`},
		{"v_utf8", "Utf8", `Utf8("кофе")`},
		{"v_uuid", "Uuid", `Uuid("f9d5cc3f-f1dc-4d9c-b97e-766e57ca4ccb")`},
		{"v_yson", "Yson", `Yson(@@{a=[1;2]}@@)`},
		{"v_json", "Json", `Json(@@{"a":[true,2]}@@)`},
		{"v_decimal", "Decimal(22,9)", `CAST("1234567890123.123456789" AS Decimal(22,9))`},
		{"v_date", "Date", `Date("2022-02-22")`},
		{"v_datetime", "Datetime", `Datetime("2022-02-22T13:14:15Z")`},
		{"v_timestamp", "Timestamp", `Timestamp("2022-02-22T13:14:15.123456Z")`},
		{"v_interval", "Interval", `Interval("-PT1.000001S")`},
		{"v_date32", "Date32", `Date32("1945-05-09")`},
		{"v_datetime64", "Datetime64", `Datetime64("1945-05-09T13:14:15Z")`},
		{"v_timestamp64", "Timestamp64", `Timestamp64("2500-01-01T00:00:00.000001Z")`},
		{"v_interval64", "Interval64", `Interval64("-PT1.000001S")`},
		{"v_json_document", "JsonDocument", `JsonDocument(@@{"a":[true,2]}@@)`},
		{"v_dy_number", "DyNumber", `DyNumber("1.1234567890123456789012345678901234567")`},
	}
	definitions, names, expressions := []string{"id Uint64"}, []string{"id"}, []string{"1ul"}
	for _, column := range columns {
		definitions = append(definitions, column.name+" "+column.typ)
		names = append(names, column.name)
		expressions = append(expressions, column.expr)
	}
	for _, name := range []string{src, dst} {
		env.executeScheme(fmt.Sprintf("CREATE TABLE `%s` (%s, PRIMARY KEY (id))", name, strings.Join(definitions, ", ")))
	}
	env.executeScheme(fmt.Sprintf("ALTER TABLE `%s` ADD CHANGEFEED changes WITH (FORMAT = \"JSON\", MODE = \"UPDATES\", VIRTUAL_TIMESTAMPS = TRUE, RESOLVED_TIMESTAMPS = Interval(\"PT1S\"))", src))
	env.executeScheme(fmt.Sprintf("ALTER TOPIC `%s` ADD CONSUMER %s", stream.topic, stream.consumer))

	columnList := strings.Join(names, ", ")
	err := env.client.TableClient.DoTx(env.ctx, func(ctx context.Context, tx table.TransactionActor) error {
		_, err := tx.Execute(ctx, fmt.Sprintf("UPSERT INTO `%s` (%s) VALUES (%s)", src, columnList, strings.Join(expressions, ", ")), nil)
		return err
	})
	require.NoError(t, err)

	// Compare YSON values in the same encoding.
	readColumns := strings.Replace(columnList, "v_yson", "Yson::SerializeText(Yson::Parse(v_yson)) AS v_yson", 1)
	readRow := func(name string) []ydbtypes.Value {
		values := make([]ydbtypes.Value, len(names))
		destinations := make([]indexed.RequiredOrOptional, len(names))
		for i := range values {
			destinations[i] = &values[i]
		}
		err := env.client.TableClient.DoTx(env.ctx, func(ctx context.Context, tx table.TransactionActor) error {
			result, err := tx.Execute(ctx, fmt.Sprintf("SELECT %s FROM `%s` WHERE id = 1ul", readColumns, name), nil)
			if err != nil {
				return err
			}
			defer result.Close()
			if !result.NextResultSet(ctx) || !result.NextRow() {
				return fmt.Errorf("row not found in %s: %v", name, result.Err())
			}
			return result.Scan(destinations...)
		})
		require.NoError(t, err)
		return values
	}
	run := env.startProcessor()
	defer run.stop()
	replicateAndCompare := func() {
		t.Helper()
		want := readRow(src)
		for {
			stats, err := run.processor.DoReplication(run.ctx, run.dstTables, run.executeTransaction)
			require.NoError(t, err)
			if stats.ModificationsCount > 0 {
				break
			}
		}
		got := readRow(dst)
		for i, name := range names {
			require.Equal(t, want[i], got[i], "column %s", name)
		}
	}
	replicateAndCompare()

	// Clear previously replicated values to verify that explicit NULL updates are applied.
	assignments := make([]string, 0, len(columns))
	for _, column := range columns {
		assignments = append(assignments, column.name+" = NULL")
	}
	err = env.client.TableClient.DoTx(env.ctx, func(ctx context.Context, tx table.TransactionActor) error {
		_, err := tx.Execute(ctx, fmt.Sprintf("UPDATE `%s` SET %s WHERE id = 1ul", src, strings.Join(assignments, ", ")), nil)
		return err
	})
	require.NoError(t, err)
	replicateAndCompare()
}
