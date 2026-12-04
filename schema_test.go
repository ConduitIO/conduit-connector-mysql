// Copyright © 2024 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/google/go-cmp/cmp"
	"github.com/iskorotkov/avro/v2"
	"github.com/matryer/is"
)

// nullableField is a field of the union of null and t: the schema of a column
// that may hold NULL.
func nullableField(is *is.I, fieldName string, t avro.Type) *avro.Field {
	u, err := avro.NewUnionSchema([]avro.Schema{avro.NewPrimitiveSchema(avro.Null, nil), avro.NewPrimitiveSchema(t, nil)})
	is.NoErr(err)
	field, err := avro.NewField(fieldName, u, avro.WithDefault(nil))
	is.NoErr(err)

	return field
}

// nullableDecimalField is a nullable DECIMAL(p,s) under types.decimal=string: the
// union with null, default null, and the mysql.type property.
func nullableDecimalField(is *is.I, fieldName string, p, sc int) *avro.Field {
	u, err := avro.NewUnionSchema([]avro.Schema{avro.NewPrimitiveSchema(avro.Null, nil), avro.NewPrimitiveSchema(avro.String, nil)})
	is.NoErr(err)
	field, err := avro.NewField(fieldName, u, avro.WithDefault(nil),
		avro.WithProps(map[string]any{"mysql.type": fmt.Sprintf("decimal(%d,%d)", p, sc)}))
	is.NoErr(err)

	return field
}

func nullableFixed8ByteField(is *is.I, fieldName string) *avro.Field {
	fixed, err := avro.NewFixedSchema(fieldName+"_fixed", "", 8, nil)
	is.NoErr(err)
	u, err := avro.NewUnionSchema([]avro.Schema{avro.NewPrimitiveSchema(avro.Null, nil), fixed})
	is.NoErr(err)
	field, err := avro.NewField(fieldName, u, avro.WithDefault(nil))
	is.NoErr(err)

	return field
}

func toMap(is *is.I, bs []byte) map[string]any {
	m := map[string]any{}
	is.NoErr(json.Unmarshal(bs, &m))

	return m
}

func expectedKeyRecordSchema(is *is.I, tableName string) map[string]any {
	recordSchema, err := avro.NewRecordSchema(tableName+"_key", "mysql", []*avro.Field{
		nullableField(is, "f1", avro.String),
	})
	is.NoErr(err)

	bs, err := recordSchema.MarshalJSON()
	is.NoErr(err)

	return toMap(is, bs)
}

type SchemaAllTypes struct {
	// Note: the go types specified here for each column aren't really relevant for
	// the schema tests, we just need the gorm struct tags. We use the avro
	// equivalent in go though to be consistent.

	// Signed Numeric Types
	TinyIntCol   int32 `gorm:"column:tiny_int_col;type:tinyint"`
	SmallIntCol  int32 `gorm:"column:small_int_col;type:smallint"`
	MediumIntCol int32 `gorm:"column:medium_int_col;type:mediumint"`
	IntCol       int32 `gorm:"column:int_col;type:int"`
	BigIntCol    int64 `gorm:"column:big_int_col;type:bigint"`

	// Signed Numeric Types with n-digits
	TinyIntDCol   int32 `gorm:"column:tiny_int_d_col;type:tinyint(1)"`
	SmallIntDCol  int32 `gorm:"column:small_int_d_col;type:smallint(2)"`
	MediumIntDCol int32 `gorm:"column:medium_int_d_col;type:mediumint(3)"`
	IntDCol       int32 `gorm:"column:int_d_col;type:int(5)"`
	BigIntDCol    int64 `gorm:"column:big_int_d_col;type:bigint(11)"`

	// Unsigned Numeric Types
	UTinyIntCol   int32 `gorm:"column:utiny_int_col;type:tinyint unsigned"`
	USmallIntCol  int32 `gorm:"column:usmall_int_col;type:smallint unsigned"`
	UMediumIntCol int32 `gorm:"column:umedium_int_col;type:mediumint unsigned"`
	UIntCol       int32 `gorm:"column:uint_col;type:int unsigned"`
	UBigIntCol    int64 `gorm:"column:ubig_int_col;type:bigint unsigned"`

	DecimalCol float64 `gorm:"column:decimal_col;type:decimal(10,2)"`
	FloatCol   float32 `gorm:"column:float_col;type:float(24)"`
	DoubleCol  float64 `gorm:"column:double_col;type:double"`

	// Unsigned Numeric Types with n-digits
	UTinyIntDCol   int32 `gorm:"column:utiny_int_d_col;type:tinyint(1) unsigned"`
	USmallIntDCol  int32 `gorm:"column:usmall_int_d_col;type:smallint(2) unsigned"`
	UMediumIntDCol int32 `gorm:"column:umedium_int_d_col;type:mediumint(3) unsigned"`
	UIntDCol       int32 `gorm:"column:uint_d_col;type:int(8) unsigned"`
	UBigIntDCol    int64 `gorm:"column:ubig_int_d_col;type:bigint(12) unsigned"`

	DoubleDCol float64 `gorm:"column:double_d_col;type:double(10,2)"`

	// Bit Types (most common)
	Bit1Col  []byte `gorm:"column:bit1_col;type:bit(1)"`
	Bit8Col  []byte `gorm:"column:bit8_col;type:bit(8)"`
	Bit64Col []byte `gorm:"column:bit64_col;type:bit(64)"`

	// String Types
	CharCol       string `gorm:"column:char_col;type:char(10)"`
	VarcharCol    string `gorm:"column:varchar_col;type:varchar(255)"`
	TinyTextCol   string `gorm:"column:tiny_text_col;type:tinytext"`
	TextCol       string `gorm:"column:text_col;type:text"`
	MediumTextCol string `gorm:"column:medium_text_col;type:mediumtext"`
	LongTextCol   string `gorm:"column:long_text_col;type:longtext"`

	// Binary Types
	BinaryCol     []byte `gorm:"column:binary_col;type:binary(10)"`
	VarbinaryCol  []byte `gorm:"column:varbinary_col;type:varbinary(255)"`
	TinyBlobCol   []byte `gorm:"column:tiny_blob_col;type:tinyblob"`
	BlobCol       []byte `gorm:"column:blob_col;type:blob"`
	MediumBlobCol []byte `gorm:"column:medium_blob_col;type:mediumblob"`
	LongBlobCol   []byte `gorm:"column:long_blob_col;type:longblob"`

	// Date and Time Types
	DateCol      time.Time `gorm:"column:date_col;type:date"`
	TimeCol      time.Time `gorm:"column:time_col;type:time"`
	DateTimeCol  time.Time `gorm:"column:datetime_col;type:datetime"`
	TimestampCol time.Time `gorm:"column:timestamp_col;type:timestamp"`
	YearCol      int       `gorm:"column:year_col;type:year"`

	// Other Types

	// enum and set datatypes are omitted, as they are difficult to test on CDC mode.
	// In the future we might want to also test those cases.
	JSONCol string `gorm:"column:json_col;type:json"`
}

func expectedPayloadRecordSchema(is *is.I, tableName string) map[string]any {
	fields := []*avro.Field{
		// Signed Numeric Types
		nullableField(is, "tiny_int_col", avro.Int),
		nullableField(is, "small_int_col", avro.Int),
		nullableField(is, "medium_int_col", avro.Int),
		nullableField(is, "int_col", avro.Int),
		nullableField(is, "big_int_col", avro.Long),

		// Signed Numeric Types with n-digits
		nullableField(is, "tiny_int_d_col", avro.Int),
		nullableField(is, "small_int_d_col", avro.Int),
		nullableField(is, "medium_int_d_col", avro.Int),
		nullableField(is, "int_d_col", avro.Int),
		nullableField(is, "big_int_d_col", avro.Long),

		// Unsigned Numeric Types
		nullableField(is, "utiny_int_col", avro.Int),
		nullableField(is, "usmall_int_col", avro.Int),
		nullableField(is, "umedium_int_col", avro.Int),
		nullableField(is, "uint_col", avro.Long),
		nullableField(is, "ubig_int_col", avro.Long),

		nullableDecimalField(is, "decimal_col", 10, 2),
		nullableField(is, "float_col", avro.Float),
		nullableField(is, "double_col", avro.Double),

		// Unsigned Numeric Types with n-digits
		nullableField(is, "utiny_int_d_col", avro.Int),
		nullableField(is, "usmall_int_d_col", avro.Int),
		nullableField(is, "umedium_int_d_col", avro.Int),
		nullableField(is, "uint_d_col", avro.Long),
		nullableField(is, "ubig_int_d_col", avro.Long),

		nullableField(is, "double_d_col", avro.Double),

		nullableFixed8ByteField(is, "bit1_col"),
		nullableFixed8ByteField(is, "bit8_col"),
		nullableFixed8ByteField(is, "bit64_col"),

		// String Types
		nullableField(is, "char_col", avro.String),
		nullableField(is, "varchar_col", avro.String),
		nullableField(is, "tiny_text_col", avro.String),
		nullableField(is, "text_col", avro.String),
		nullableField(is, "medium_text_col", avro.String),
		nullableField(is, "long_text_col", avro.String),

		// Binary Types
		nullableField(is, "binary_col", avro.Bytes),
		nullableField(is, "varbinary_col", avro.Bytes),
		nullableField(is, "tiny_blob_col", avro.Bytes),
		nullableField(is, "blob_col", avro.Bytes),
		nullableField(is, "medium_blob_col", avro.Bytes),
		nullableField(is, "long_blob_col", avro.Bytes),

		// Date and Time Types
		nullableField(is, "date_col", avro.String),
		nullableField(is, "time_col", avro.String),
		nullableField(is, "datetime_col", avro.String),
		nullableField(is, "timestamp_col", avro.String),
		nullableField(is, "year_col", avro.Int),

		// Other Types
		nullableField(is, "json_col", avro.String),
	}

	recordSchema, err := avro.NewRecordSchema(tableName+"_payload", "mysql", fields)
	is.NoErr(err)

	bs, err := recordSchema.MarshalJSON()
	is.NoErr(err)

	return toMap(is, bs)
}

func allTypesSnapshotTestData() map[string]any {
	// The column test values are written in the avro equivalent type, and not in
	// the mysql equivalent type, so that we can properly assert that formatting
	// works as expected.

	testData := map[string]any{
		// Signed max values
		"tiny_int_col":   int32(127),
		"small_int_col":  int32(32767),
		"medium_int_col": int32(8388607),
		"int_col":        int32(2147483647),
		"big_int_col":    int64(9223372036854775807),

		// Signed Numeric Types with n-digits
		"tiny_int_d_col":   int32(1),
		"small_int_d_col":  int32(32),
		"medium_int_d_col": int32(838),
		"int_d_col":        int32(21474),
		"big_int_d_col":    int64(92233720368),

		// Unsigned max values
		"utiny_int_col":   int32(255),
		"usmall_int_col":  int32(65535),
		"umedium_int_col": int32(16777215),
		"uint_col":        int64(429496729),
		"ubig_int_col":    int64(1844674407370955161),

		// Unsigned Numeric Types with n-digits
		"utiny_int_d_col":   int32(2),
		"usmall_int_d_col":  int32(65),
		"umedium_int_d_col": int32(167),
		"uint_d_col":        int64(42949672),
		"ubig_int_d_col":    int64(184467440737),

		"double_d_col": 12345678.22,

		"float_col":       float32(123.5),
		"decimal_col":     "123.50",
		"double_col":      123.5,
		"char_col":        "char",
		"varchar_col":     "varchar",
		"tiny_text_col":   "tiny text",
		"text_col":        "text",
		"medium_text_col": "medium text",
		"long_text_col":   "long text",

		// should be 10 bytes, as specified in the gorm struct
		"binary_col":      []byte("binary    "),
		"varbinary_col":   []byte("varbinary"),
		"tiny_blob_col":   []byte("tiny blob"),
		"blob_col":        []byte("blob"),
		"medium_blob_col": []byte("medium blob"),
		"long_blob_col":   []byte("long blob"),

		// MySQL date/time types have different precision levels - truncate to match what MySQL stores
		"date_col":      time.Now().UTC().Truncate(24 * time.Hour),
		"time_col":      time.Now().UTC().Truncate(time.Second),
		"datetime_col":  time.Now().UTC().Truncate(time.Second),
		"timestamp_col": time.Now().UTC().Truncate(time.Second),

		"year_col": int32(2025),
		"json_col": `{"key": "value"}`,
	}

	testData["bit1_col"] = []byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x01}
	testData["bit8_col"] = []byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0xAB}
	testData["bit64_col"] = []byte{0x12, 0x34, 0x56, 0x78, 0x9A, 0xBC, 0xDE, 0xF0}

	return testData
}

func allTypesCDCTestData() map[string]any {
	data := allTypesSnapshotTestData()

	// for some reason canal.Canal treats json in a different manner than sqlx,
	// so we need to remove the space in between key an value.
	data["json_col"] = `{"key":"value"}`

	return data
}

func TestSchema_Payload_SQLX_Rows(t *testing.T) {
	is := is.New(t)
	db := testutils.NewDB(t)
	ctx := context.Background()

	testutils.CreateTables(is, db, &SchemaAllTypes{})

	testData := allTypesSnapshotTestData()

	is.NoErr(db.Model(&SchemaAllTypes{}).Create(&testData).Error)
	tableName := testutils.TableName(is, db, &SchemaAllTypes{})

	rows, err := db.SqlxDB.Queryx("select * from " + tableName)
	is.NoErr(err)
	colTypes, err := sqlxRowsToAvroCol(rows)
	is.NoErr(err)

	// Test payload schema
	payloadSchemaManager := newSchemaMapper(strictTypes())
	_, err = payloadSchemaManager.createPayloadSchema(ctx, tableName, colTypes)
	is.NoErr(err)

	row := db.SqlxDB.QueryRowx("select * from " + tableName)
	dest := map[string]any{}
	is.NoErr(row.MapScan(dest))

	formatted := map[string]any{}
	for k, v := range dest {
		fv, err := payloadSchemaManager.formatValue(ctx, k, v)
		is.NoErr(err)
		formatted[k] = fv
	}

	s, err := schema.Get(ctx, tableName+"_payload", 1)
	is.NoErr(err)

	actualSchema := toMap(is, s.Bytes)
	expectedSchema := expectedPayloadRecordSchema(is, tableName)

	is.Equal("", cmp.Diff(expectedSchema, actualSchema)) // expected schema != actual schema
	is.Equal("", cmp.Diff(testData, formatted))          // expected data != actual data
}

func TestSchema_Payload_canal_RowsEvent(t *testing.T) {
	is := is.New(t)
	db := testutils.NewDB(t)
	ctx := context.Background()

	testutils.CreateTables(is, db, &SchemaAllTypes{})

	testData := allTypesCDCTestData()

	tableName := testutils.TableName(is, db, &SchemaAllTypes{})

	rowsEvent := testutils.TriggerRowInsertEvent(ctx, is, tableName, func() {
		is.NoErr(db.Model(&SchemaAllTypes{}).Create(&testData).Error)
	})

	avroCols := make([]*avroNamedType, len(rowsEvent.Table.Columns))
	for i, col := range rowsEvent.Table.Columns {
		avroCol, err := mysqlSchemaToAvroCol(col)
		is.NoErr(err)
		avroCols[i] = avroCol
	}

	payloadSchemaManager := newSchemaMapper(strictTypes())
	_, err := payloadSchemaManager.createPayloadSchema(ctx, tableName, avroCols)
	is.NoErr(err)

	formatted := map[string]any{}
	for i, col := range rowsEvent.Table.Columns {
		fv, err := payloadSchemaManager.formatValue(ctx, col.Name, rowsEvent.Rows[0][i])
		is.NoErr(err)
		formatted[col.Name] = fv
	}

	s, err := schema.Get(ctx, tableName+"_payload", 1)
	is.NoErr(err)

	actualSchema := toMap(is, s.Bytes)
	expectedSchema := expectedPayloadRecordSchema(is, tableName)

	is.Equal("", cmp.Diff(expectedSchema, actualSchema)) // expected schema != actual schema
	is.Equal("", cmp.Diff(testData, formatted))          // expected data != actual data
}

func TestSchema_Key(t *testing.T) {
	is := is.New(t)
	db := testutils.NewDB(t)
	ctx := context.Background()

	type SchemaExample struct {
		ID int    `gorm:"column:id;type:int"`
		F1 string `gorm:"column:f1;type:varchar(255)"`
	}

	testutils.CreateTables(is, db, &SchemaExample{})

	is.NoErr(db.Create(&SchemaExample{ID: 1, F1: "test"}).Error)
	tableName := testutils.TableName(is, db, &SchemaExample{})

	rows, err := db.SqlxDB.Queryx("select * from " + tableName)
	is.NoErr(err)

	colTypes, err := sqlxRowsToAvroCol(rows)
	is.NoErr(err)

	keySchemaManager := newSchemaMapper(strictTypes())

	var f1Col *avroNamedType
	for _, colType := range colTypes {
		if colType.Name == "f1" {
			f1Col = colType
			break
		}
	}

	_, err = keySchemaManager.createKeySchema(ctx, tableName, []*avroNamedType{f1Col})
	is.NoErr(err)

	s, err := schema.Get(ctx, tableName+"_key", 1)
	is.NoErr(err)

	actualKeySchema := toMap(is, s.Bytes)
	expectedKeySchema := expectedKeyRecordSchema(is, tableName)

	is.Equal("", cmp.Diff(expectedKeySchema, actualKeySchema))
}
