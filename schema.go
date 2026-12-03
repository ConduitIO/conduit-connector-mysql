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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/schema"
	mysqlschema "github.com/go-mysql-org/go-mysql/schema"
	"github.com/iskorotkov/avro/v2"
	"github.com/jmoiron/sqlx"
)

// schemaMapper maps mysql schemas to conduit avro schemas, and it uses them to
// format values.
type schemaMapper struct {
	schema   *schemaSubjectVersion
	colTypes map[string]*avroNamedType
	// table is the table the schema describes, for error messages.
	table string
	// types is the type configuration the schema and the values follow.
	types *typesState
}

func newSchemaMapper(types *typesState) *schemaMapper {
	if types == nil {
		types = legacyTypes()
	}
	return &schemaMapper{
		colTypes: make(map[string]*avroNamedType),
		types:    types,
	}
}

type avroType struct {
	Type   avro.Type
	isBit  bool
	isDate bool

	// isDecimal marks DECIMAL and NUMERIC. Under types.decimal=string they are
	// carried as the exact decimal text (see formatDecimal), under double as a
	// double (see shapeColumns).
	isDecimal bool

	// unsignedBigint marks BIGINT UNSIGNED, which is a long, or a string under
	// types.bigintUnsigned=string.
	unsignedBigint bool
}

var sqlColtypeToAvroTypeMap = map[string]avroType{
	// Numeric types
	"TINYINT":   {Type: avro.Int},
	"SMALLINT":  {Type: avro.Int},
	"MEDIUMINT": {Type: avro.Int},
	"INT":       {Type: avro.Int},
	"BIGINT":    {Type: avro.Long},

	"UNSIGNED TINYINT":   {Type: avro.Int},
	"UNSIGNED SMALLINT":  {Type: avro.Int},
	"UNSIGNED MEDIUMINT": {Type: avro.Int},
	"UNSIGNED INT":       {Type: avro.Long},
	"UNSIGNED BIGINT":    {Type: avro.Long, unsignedBigint: true},

	"FLOAT":   {Type: avro.Float},
	"DECIMAL": {Type: avro.Double, isDecimal: true},
	"NUMERIC": {Type: avro.Double, isDecimal: true},
	"DOUBLE":  {Type: avro.Double},
	"BIT":     {Type: avro.Fixed, isBit: true},

	// String types
	"CHAR":       {Type: avro.String},
	"VARCHAR":    {Type: avro.String},
	"TINYTEXT":   {Type: avro.String},
	"TEXT":       {Type: avro.String},
	"MEDIUMTEXT": {Type: avro.String},
	"LONGTEXT":   {Type: avro.String},

	// Binary types
	"BINARY":     {Type: avro.Bytes},
	"VARBINARY":  {Type: avro.Bytes},
	"TINYBLOB":   {Type: avro.Bytes},
	"BLOB":       {Type: avro.Bytes},
	"MEDIUMBLOB": {Type: avro.Bytes},
	"LONGBLOB":   {Type: avro.Bytes},

	// Date and type types
	"DATE":      {Type: avro.String, isDate: true},
	"TIME":      {Type: avro.String, isDate: true},
	"DATETIME":  {Type: avro.String, isDate: true},
	"TIMESTAMP": {Type: avro.String, isDate: true},
	"YEAR":      {Type: avro.Int, isDate: true},

	// Misc
	"ENUM": {Type: avro.String},
	"SET":  {Type: avro.String},
	"JSON": {Type: avro.String},
}

type avroNamedType struct {
	avroType
	Name string

	// nullable: strict mode only. The column may hold NULL, so its Avro field is
	// a union with null and a NULL is carried as nil. Set by shapeColumns from
	// information_schema; a NOT NULL column stays bare.
	nullable bool

	// precision and scale of a DECIMAL column. scale is what a decimal read from
	// the binlog is printed with, so that it matches the snapshot's text.
	precision, scale int

	// enumValues and setValues are the members of an ENUM or SET column, from the
	// table definition canal read. A binlog row carries an ENUM as the index of its
	// label and a SET as a bit mask; the snapshot's driver returns the text.
	enumValues, setValues []string

	// props are Avro field properties (strict mode: "mysql.type" on a DECIMAL).
	// Advisory: a processor that re-encodes the record drops them.
	props map[string]any

	// shaped: shapeColumns has applied the type configuration.
	shaped bool

	// dbType is the driver's type name for the column, lowercase and without
	// "unsigned". Empty when the column did not come from a query.
	dbType string
}

func sqlxRowsToAvroCol(rows *sqlx.Rows) ([]*avroNamedType, error) {
	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve column types: %w", err)
	}

	avroCols := make([]*avroNamedType, len(colTypes))
	for i, colType := range colTypes {
		avroType, ok := sqlColtypeToAvroTypeMap[colType.DatabaseTypeName()]
		if !ok {
			return nil, fmt.Errorf(
				"failed to retrieve column type %s for %s",
				colType.DatabaseTypeName(), colType.Name(),
			)
		}

		avroCol := &avroNamedType{
			avroType: avroType,
			Name:     colType.Name(),
			dbType:   strings.TrimPrefix(strings.ToLower(colType.DatabaseTypeName()), "unsigned "),
		}
		if precision, scale, ok := colType.DecimalSize(); ok && avroType.isDecimal {
			avroCol.precision, avroCol.scale = int(precision), int(scale)
		}
		if colType.DatabaseTypeName() == "BIT" {
			avroCol.isBit = true
		}

		avroCols[i] = avroCol
	}

	return avroCols, nil
}

var mysqlschemaTypeToAvroTypeMap = map[int]avroType{
	// Numeric types
	mysqlschema.TYPE_NUMBER:     {Type: avro.Int},
	mysqlschema.TYPE_FLOAT:      {Type: avro.Float},
	mysqlschema.TYPE_DECIMAL:    {Type: avro.Double, isDecimal: true},
	mysqlschema.TYPE_MEDIUM_INT: {Type: avro.Int},

	// String types
	mysqlschema.TYPE_STRING: {Type: avro.String},
	mysqlschema.TYPE_ENUM:   {Type: avro.String},
	mysqlschema.TYPE_SET:    {Type: avro.String},

	// Binary types
	mysqlschema.TYPE_BINARY: {Type: avro.Bytes},
	mysqlschema.TYPE_BIT:    {Type: avro.Fixed, isBit: true},

	// Date and time types
	mysqlschema.TYPE_DATETIME:  {Type: avro.String, isDate: true},
	mysqlschema.TYPE_TIMESTAMP: {Type: avro.String, isDate: true},
	mysqlschema.TYPE_DATE:      {Type: avro.String, isDate: true},
	mysqlschema.TYPE_TIME:      {Type: avro.String, isDate: true},

	// Misc
	mysqlschema.TYPE_JSON:  {Type: avro.String},
	mysqlschema.TYPE_POINT: {Type: avro.String},
}

var rawTypeToAvroTypeMap = map[string]avro.Type{
	"bigint":          avro.Long,
	"bigint unsigned": avro.Long,
	"tinyblob":        avro.Bytes,
	"blob":            avro.Bytes,
	"mediumblob":      avro.Bytes,
	"longblob":        avro.Bytes,
}

var rawTypeRe = regexp.MustCompile(`(\([^)]+\))`)

func mysqlSchemaToAvroCol(tableCol mysqlschema.TableColumn) (*avroNamedType, error) {
	avroType, ok := mysqlschemaTypeToAvroTypeMap[tableCol.Type]
	if !ok {
		return nil, fmt.Errorf("unsupported column type %s for column %s", tableCol.RawType, tableCol.Name)
	}

	// Numeric type names could contain the total number of digits that can be stored.
	// Remove any value in parenthesis to understand real type.
	// https://dev.mysql.com/doc/refman/8.0/en/numeric-type-syntax.html
	rawType := rawTypeRe.ReplaceAllString(tableCol.RawType, "")

	if rawType == "int unsigned" {
		avroType.Type = avro.Long
	}

	if tableCol.Type == mysqlschema.TYPE_FLOAT && rawType == "double" {
		avroType.Type = avro.Double
	}

	avroColType := &avroNamedType{avroType: avroType, Name: tableCol.Name}
	avroColType.precision, avroColType.scale = decimalSize(tableCol.RawType)
	finalType, ok := rawTypeToAvroTypeMap[rawType]
	if ok {
		avroColType.Type = finalType
	}
	avroColType.unsignedBigint = rawType == "bigint unsigned"
	avroColType.enumValues, avroColType.setValues = tableCol.EnumValues, tableCol.SetValues

	return avroColType, nil
}

func colTypeToAvroField(avroCol *avroNamedType) (*avro.Field, error) {
	fieldSchema, err := columnSchema(avroCol)
	if err != nil {
		return nil, err
	}
	if avroCol.nullable {
		if fieldSchema, err = nullableOf(fieldSchema); err != nil {
			return nil, fmt.Errorf("failed to create avro field for column %s: %w", avroCol.Name, err)
		}
	}

	var opts []avro.SchemaOption
	if avroCol.nullable {
		opts = append(opts, avro.WithDefault(nil)) // a NULL column defaults to null
	}
	if avroCol.props != nil {
		opts = append(opts, avro.WithProps(avroCol.props))
	}
	field, err := avro.NewField(avroCol.Name, fieldSchema, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create avro field for column %s: %w", avroCol.Name, err)
	}

	return field, nil
}

// columnSchema is the Avro type of a column, before nullability is applied.
func columnSchema(avroCol *avroNamedType) (avro.Schema, error) {
	if !avroCol.isBit {
		return avro.NewPrimitiveSchema(avroCol.Type, nil), nil
	}

	// Current limitations in the mysql driver that we use don't allow use
	// to get the N from BIT(N) mysql columns. To track support for this
	// feature refer to https://github.com/go-sql-driver/mysql/issues/1672
	const fixed8Size = 8

	fixed, err := avro.NewFixedSchema(avroCol.Name+"_fixed", "", fixed8Size, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create fixed schema for bit column %s: %w", avroCol.Name, err)
	}

	return fixed, nil
}

// nullableOf is the Avro union of null and s, null first so that a NULL column's
// default is null.
func nullableOf(s avro.Schema) (avro.Schema, error) {
	u, err := avro.NewUnionSchema([]avro.Schema{avro.NewPrimitiveSchema(avro.Null, nil), s})
	if err != nil {
		return nil, fmt.Errorf("failed to create nullable union: %w", err)
	}
	return u, nil
}

// decimalSizeRe reads the precision and scale of "decimal(30,10)" or
// "numeric(10, 2) unsigned".
var decimalSizeRe = regexp.MustCompile(`(?i)^(?:decimal|numeric)\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)`)

// decimalSize is the precision and scale of a DECIMAL column type; scale is 0 for
// "decimal(10)", and both are 0 for anything else.
func decimalSize(rawType string) (precision, scale int) {
	m := decimalSizeRe.FindStringSubmatch(strings.TrimSpace(rawType))
	if len(m) < 3 {
		return 0, 0
	}
	precision, _ = strconv.Atoi(m[1])
	if m[2] != "" {
		scale, _ = strconv.Atoi(m[2])
	}
	return precision, scale
}

type schemaSubjectVersion struct {
	subject string
	version int
}

func (s *schemaMapper) createPayloadSchema(
	ctx context.Context, schemaName string, colTypes []*avroNamedType,
) (*schemaSubjectVersion, error) {
	s.table = schemaName
	return s.createSchema(ctx, schemaName+"_payload", colTypes)
}

func (s *schemaMapper) createKeySchema(
	ctx context.Context, schemaName string, colTypes []*avroNamedType,
) (*schemaSubjectVersion, error) {
	s.table = schemaName
	return s.createSchema(ctx, schemaName+"_key", colTypes)
}

// buildRecordSchema is the record schema createSchema registers for a table.
// It is a function of its own so the Avro compatibility test pins exactly what
// is registered (name, namespace, field order), not a copy of it.
func buildRecordSchema(table string, mysqlCols []*avroNamedType) (*avro.RecordSchema, error) {
	fields := make([]*avro.Field, 0, len(mysqlCols))
	for _, colType := range mysqlCols {
		field, err := colTypeToAvroField(colType)
		if err != nil {
			return nil, fmt.Errorf("failed to create payload schema: %w", err)
		}

		fields = append(fields, field)
	}

	recordSchema, err := avro.NewRecordSchema(table, "mysql", fields)
	if err != nil {
		return nil, fmt.Errorf("failed to create payload schema: %w", err)
	}

	return recordSchema, nil
}

func (s *schemaMapper) createSchema(
	ctx context.Context, table string, mysqlCols []*avroNamedType,
) (*schemaSubjectVersion, error) {
	if s.schema != nil {
		return s.schema, nil
	}

	if err := s.shapeColumns(ctx, mysqlCols); err != nil {
		return nil, err
	}
	recordSchema, err := buildRecordSchema(table, mysqlCols)
	if err != nil {
		return nil, err
	}
	for _, colType := range mysqlCols {
		s.colTypes[colType.Name] = colType
	}

	// Strict registers json.Marshal(recordSchema): String() is the canonical form
	// and drops field defaults and properties. Legacy keeps String(), so its
	// pipelines do not get a new schema version for nothing.
	text := []byte(recordSchema.String())
	if s.types.cfg.strict() {
		if text, err = json.Marshal(recordSchema); err != nil {
			return nil, fmt.Errorf("failed to marshal payload schema: %w", err)
		}
	}
	schema, err := schema.Create(ctx, schema.TypeAvro, recordSchema.Name(), text)
	if err != nil {
		return nil, fmt.Errorf("failed to create payload schema: %w", err)
	}

	s.schema = &schemaSubjectVersion{
		subject: schema.Subject,
		version: schema.Version,
	}

	return s.schema, nil
}

// shapeColumns applies the type configuration to the columns of a table: the Avro
// type of a DECIMAL and of a BIGINT UNSIGNED, and, in strict mode, nullability
// (from information_schema, for the snapshot and for CDC alike, so both build
// the schema from one source of truth) and the DECIMAL's precision and scale as
// a field property. It is idempotent per column.
func (s *schemaMapper) shapeColumns(ctx context.Context, cols []*avroNamedType) error {
	cfg := s.types.cfg

	var nullable map[string]bool
	if cfg.strict() {
		names := make([]string, len(cols))
		for i, c := range cols {
			names[i] = c.Name
		}
		var err error
		if nullable, err = s.types.columnNullability(ctx, s.table, names); err != nil {
			return err
		}
	}

	for _, c := range cols {
		if c.shaped {
			continue
		}
		c.shaped = true

		if c.isDecimal {
			c.Type = avro.Double
			if cfg.Decimal == common.TypesDecimalString {
				c.Type = avro.String
			}
			if cfg.strict() && c.precision > 0 {
				c.props = map[string]any{"mysql.type": fmt.Sprintf("decimal(%d,%d)", c.precision, c.scale)}
			}
		}
		if c.unsignedBigint && cfg.BigintUnsigned == common.TypesBigintString {
			c.Type = avro.String
		}
		if cfg.strict() {
			// nil map: no database (tests), every column is nullable.
			n, known := nullable[strings.ToLower(c.Name)]
			c.nullable = nullable == nil || (known && n)
		}
	}
	return nil
}

// formatValue uses the stored avro types to format the incoming value as an
// avro type. This way we can better control what the mysql driver returns. It
// should be called after creating the schema, otherwise it won't do anything.
//
// It returns an error, and no value, for a value the column's schema type
// cannot hold (see CodeUnsignedOverflow). The caller must not emit the record.
//
//nolint:maintidx // one switch over the Avro types, as before
func (s *schemaMapper) formatValue(ctx context.Context, column string, value any) (any, error) {
	t, found := s.colTypes[column]
	if !found {
		// In snapshot mode, this should never happen.
		// In CDC mode, to prevent getting into here we make sure to instantiate the
		// schema mapper for each row event.
		sdk.Logger(ctx).Warn().Msgf("column \"%v\" not found", column)
		return value, nil
	}

	// Each of the following branches handles different datatype parsing
	// behaviour between database/sql and go-mysql-org/go-mysql/canal
	// dependencies. We need this to make sure that a row emitted in snapshot mode
	// and updated in cdc mode have the same schema.

	if value == nil {
		return s.formatNull(column, t)
	}

	if t.isDecimal {
		return s.formatDecimal(column, t, value)
	}
	if t.unsignedBigint && t.Type == avro.String {
		return s.formatUnsignedString(column, value)
	}

	switch t.Type {
	case avro.String:
		switch v := value.(type) {
		case int64:
			if label, ok := enumSetLabel(t, v); ok {
				return label, nil
			}
		case []uint8:
			return string(v), nil
		case string:
			if !t.isDate {
				return v, nil
			}

			t, err := time.Parse(time.DateOnly, v)
			if err != nil {
				// Not a plain date (DATETIME, TIME): delivered as the text.
				return v, nil //nolint:nilerr // the text is the value
			}
			return t, nil
		}
	case avro.Int:
		switch v := value.(type) {
		case int:
			if v <= math.MaxInt32 && v >= math.MinInt32 {
				return int32(v), nil
			}
			if err := s.outOfRange(ctx, t, v); err != nil {
				return nil, err
			}

		case int8:
			return int32(v), nil
		case int16:
			return int32(v), nil
		case int64:
			if v >= math.MinInt32 && v <= math.MaxInt32 {
				return int32(v), nil
			}

			if err := s.outOfRange(ctx, t, v); err != nil {
				return nil, err
			}
		case uint8:
			return int32(v), nil
		case uint16:
			return int32(v), nil
		case uint32:
			if v <= math.MaxInt32 {
				return int32(v), nil
			}

			if err := s.outOfRange(ctx, t, v); err != nil {
				return nil, err
			}
		case uint64:
			if v <= math.MaxInt32 {
				return int32(v), nil
			}

			if err := s.outOfRange(ctx, t, v); err != nil {
				return nil, err
			}
		}

		return value, nil
	case avro.Long:
		switch v := value.(type) {
		case int:
			return int64(v), nil
		case []uint8:
			// In a snapshot the driver returns a BIGINT UNSIGNED above
			// 2^63-1 as its decimal digits (it has no Go integer type for
			// it). This branch used to fold the bytes as a big-endian
			// integer, a leftover from when BIT mapped to long, and emitted a
			// valid but wrong number (18446744073709551615 became
			// 3474867090068222261). BIT maps to fixed. Digits of any
			// integer are accepted, so the column's signedness does not
			// matter here.
			if i, err := strconv.ParseInt(string(v), 10, 64); err == nil {
				return i, nil
			}
			u, err := strconv.ParseUint(string(v), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("column %s.%s: unexpected %d byte value for an Avro long: %w", s.table, column, len(v), numberCause(err))
			}
			return s.unsignedToLong(column, u)
		case uint32:
			return int64(v), nil
		case uint64:
			// CDC: canal returns every BIGINT UNSIGNED as uint64.
			return s.unsignedToLong(column, v)
		}

		return value, nil
	case avro.Double:
		switch v := value.(type) {
		case string:
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				// Unchanged here: the encoder rejects the text, so the record
				// is not emitted. A stable error is part of #3040.
				return v, nil //nolint:nilerr // see above
			}

			return f, nil
		case []byte:
			f, err := strconv.ParseFloat(string(v), 64)
			if err != nil {
				return v, nil //nolint:nilerr // as for string above
			}

			return f, nil
		}
	case avro.Boolean:
		switch v := value.(type) {
		case int8:
			return v != 0, nil
		case uint8:
			return v != 0, nil
		}
	case avro.Fixed:
		switch v := value.(type) {
		case int64:
			// canal.Canal parses mysql bit column as an int64, so to be
			// consistent with snapshot mode we need to manually parse the int
			// into a slice of bytes.
			return int64ToBytes(v), nil
		case []byte:
			if t.isBit {
				// Because of our current limitation at
				// https://github.com/go-sql-driver/mysql/issues/1672
				// we map BIT(N) columns to avro fixed[8] data type, so we need to
				// do this.
				byte8Table := [8]byte{}

				// Should never happen, but just in case.
				if len(v) > 8 {
					v = v[len(v)-8:]
				}
				copy(byte8Table[8-len(v):], v)

				return byte8Table[:], nil
			}
		}
	case avro.Bytes:
		if v, ok := value.(string); ok {
			return []byte(v), nil
		}
	default:
		return value, nil
	}
	return value, nil
}

// formatNull is the value of a SQL NULL.
//
// Invariant 6: in strict mode a NULL stays NULL. In legacy mode it becomes the
// type's zero value, which no consumer can tell from a real 0, "" or false: that
// is what legacy keeps for existing pipelines (warned per column at Open) and
// strict removes. A nil for a NOT NULL column can only mean the row image did not
// carry the column; it halts instead of passing through.
//
// guard: null-stays-null tests=TestSchemaMapper_NullHandlingByMode|TestSource_TypesStrict_NullsAndDecimals
func (s *schemaMapper) formatNull(column string, t *avroNamedType) (any, error) {
	if !s.types.cfg.strict() {
		return defaultValueForType(t.Type), nil
	}
	if !t.nullable {
		return nil, newError(ErrNullInNotNull, CodeNullInNotNull, "binlog_row_image",
			"set binlog_row_image=FULL on the server and for every writer session, and reconnect the writers; sessions "+
				"keep the value they started with",
			"column %s.%s is NOT NULL but its value arrived as NULL, which means the row image did not carry it",
			s.table, column)
	}
	return nil, nil //nolint:nilnil // nil is the value: SQL NULL
}

// formatUnsignedString is a BIGINT UNSIGNED under types.bigintUnsigned=string: the
// decimal digits, whatever the driver or canal hands over.
func (s *schemaMapper) formatUnsignedString(column string, value any) (any, error) {
	switch v := value.(type) {
	case []byte:
		if _, err := strconv.ParseUint(string(v), 10, 64); err != nil {
			return nil, fmt.Errorf("column %s.%s: unexpected %d byte value for an unsigned bigint: %w", s.table, column, len(v), numberCause(err))
		}
		return string(v), nil
	case uint64:
		return strconv.FormatUint(v, 10), nil
	case uint32:
		return strconv.FormatUint(uint64(v), 10), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case int:
		return strconv.Itoa(v), nil
	case string:
		return v, nil
	}
	return value, nil
}

// outOfRange handles an integer outside its Avro type. Strict halts with the
// overflow error; legacy keeps logging and passing the raw value on.
//
// Invariant 6: a value the schema type cannot hold is never coerced silently.
func (s *schemaMapper) outOfRange(ctx context.Context, t *avroNamedType, v any) error {
	if s.types.cfg.strict() {
		return s.overflowError(t.Name, fmt.Sprintf("a value of type %T outside the range of its Avro int", v))
	}
	sdk.Logger(ctx).Warn().Msgf("value of type %T for column %s is out of range and cannot be encoded in avro int", v, t.Name)
	return nil
}

// formatDecimal carries a DECIMAL or NUMERIC value: the exact decimal text under
// types.decimal=string, a double otherwise.
//
// A snapshot's driver returns the digits as bytes; canal returns a decimal (it is
// configured with UseDecimal, see common.buildCanalConfig), printed with the
// column's scale so that both paths give the same text for the same row.
//
// Invariant 6: a float is refused where the text is wanted. The binlog parser of a
// compressed transaction can hand a DECIMAL over as a float64 (go-mysql decodes
// the payload with a fresh parser that drops canal's options,
// ConduitIO/go-mysql#1), and a float has already lost digits; rounding it into
// text would be the silent coercion strict removes. Under double, text that does
// not parse halts; it never falls back to the raw value.
func (s *schemaMapper) formatDecimal(column string, t *avroNamedType, value any) (any, error) {
	if t.Type == avro.String {
		switch v := value.(type) {
		case []byte:
			return string(v), nil
		case string:
			return v, nil
		case interface{ StringFixed(int32) string }:
			return v.StringFixed(int32(t.scale)), nil //nolint:gosec // scale is at most 30
		default:
			return nil, newError(ErrLossyDecimal, CodeLossyDecimal, "tables",
				"turn off binlog_transaction_compression for the writing sessions, or exclude the table, until the "+
					"binlog decoder carries decimals through compressed transactions exactly (ConduitIO/go-mysql#1)",
				"column %s.%s arrived as a %T, which has already lost the exact decimal; the source stopped instead "+
					"of emitting a rounded value", s.table, column, value)
		}
	}

	notNumber := func() error {
		return newError(ErrLossyDecimal, CodeLossyDecimal, "types.decimal",
			"the value cannot be read as a number; use types.decimal=string, or fix the data",
			"column %s.%s: a DECIMAL value does not parse as a double; the source stopped instead of emitting it raw",
			s.table, column)
	}
	switch v := value.(type) {
	case float64:
		return v, nil
	case []byte:
		f, err := strconv.ParseFloat(string(v), 64)
		if err != nil {
			return nil, notNumber()
		}
		return f, nil
	case string:
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return nil, notNumber()
		}
		return f, nil
	case interface{ Float64() (float64, bool) }:
		f, _ := v.Float64()
		return f, nil
	default:
		return nil, notNumber()
	}
}

// unsignedToLong converts an unsigned value to an Avro long, or fails with the
// overflow error.
//
// Invariant 6: a value the schema type cannot represent halts the source with
// mysql.types.unsigned_overflow. It is never wrapped, truncated or folded into
// another number, in a snapshot or in CDC, in either types mode.
func (s *schemaMapper) unsignedToLong(column string, v uint64) (any, error) {
	if v <= math.MaxInt64 {
		return int64(v), nil
	}
	return nil, s.overflowError(column, "a value above 9223372036854775807, the largest Avro long")
}

func defaultValueForType(t avro.Type) any {
	switch t {
	case avro.Array:
		return []any{}
	case avro.Map:
		return map[string]any{}
	case avro.String:
		return ""
	case avro.Bytes:
		return []byte{}
	case avro.Int:
		return int32(0)
	case avro.Long:
		return int64(0)
	case avro.Float:
		return float32(0)
	case avro.Double:
		return float64(0)
	case avro.Boolean:
		return false
	default:
		return nil
	}
}

// int64ToBytes transforms an int64 to a slice of bytes without leading zeros.
func int64ToBytes(i int64) []byte {
	bs := [8]byte{}

	//nolint:gosec // the overflow that can happen here in this case is fine.
	v := uint64(i)
	binary.BigEndian.PutUint64(bs[:], v)
	return bs[:]
}

// enumSetLabel is the text of an ENUM or SET value that arrived as a number, as a
// binlog row carries it: the 1-based index of an ENUM's label (0 is the empty
// error value), the bit mask of a SET's members (bit i is member i). It is the
// text the snapshot returns for the same row, so both paths agree. ok is false for
// any other column, and for a number the definition has no label for.
func enumSetLabel(t *avroNamedType, v int64) (string, bool) {
	switch {
	case t.enumValues != nil:
		if v == 0 {
			return "", true
		}
		if v < 0 || int(v) > len(t.enumValues) {
			return "", false
		}
		return t.enumValues[v-1], true
	case t.setValues != nil:
		var members []string
		for i, m := range t.setValues {
			if v&(1<<uint(i)) != 0 {
				members = append(members, m)
			}
		}
		return strings.Join(members, ","), true
	default:
		return "", false
	}
}
