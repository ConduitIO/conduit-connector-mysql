// Copyright © 2026 Meroxa, Inc.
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
	"errors"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	"github.com/iskorotkov/avro/v2"
	"github.com/matryer/is"
)

var (
	strictStamp  = &common.TypesStamp{Mode: "strict", Decimal: "string", BigintUnsigned: "long"}
	strictBigStr = &common.TypesStamp{Mode: "strict", Decimal: "string", BigintUnsigned: "string"}
)

func cfgOf(s *common.TypesStamp) typesConfig {
	return typesConfig{Mode: s.Mode, Decimal: s.Decimal, BigintUnsigned: s.BigintUnsigned}
}

// TestResolveTypes_TransitionTable runs every row of the design's Transition
// table, with row 1 in its N and N+1 forms, row 2 in its N+2 form for legacy, and
// row 3 in its N and N+2 forms.
func TestResolveTypes_TransitionTable(t *testing.T) {
	strictCfg := cfgOf(strictStamp)
	tests := []struct {
		name     string
		row      int
		in       typesInput
		stamp    *common.TypesStamp
		phase    typesPhase
		stage    releaseStage
		wantCode string // "" means success
		wantCfg  typesConfig
		wantFrom string // switchedFrom
	}{
		{"1 N: no position, no mode: legacy with warning", 1, typesInput{}, nil, phaseNone, stageN, "", legacyConfig, ""},
		{"1 N+1: no position, no mode: refused", 1, typesInput{}, nil, phaseNone, stageN1, CodeTypesModeRequired, typesConfig{}, ""},
		{"1 N+2: no position, no mode: refused", 1, typesInput{}, nil, phaseNone, stageN2, CodeTypesModeRequired, typesConfig{}, ""},
		{"1 other types setting without mode", 1, typesInput{Decimal: "string"}, nil, phaseNone, stageN, CodeTypesInvalid, typesConfig{}, ""},
		{"2 strict", 2, typesInput{Mode: "strict"}, nil, phaseNone, stageN, "", strictCfg, ""},
		{
			"2 strict with options", 2,
			typesInput{Mode: "strict", Decimal: "double", BigintUnsigned: "string"},
			nil, phaseNone, stageN,
			"",
			typesConfig{Mode: "strict", Decimal: "double", BigintUnsigned: "string"},
			"",
		},
		{"2 legacy at N", 2, typesInput{Mode: "legacy"}, nil, phaseNone, stageN, "", legacyConfig, ""},
		{"2 legacy at N+2 is a configuration error", 2, typesInput{Mode: "legacy"}, nil, phaseNone, stageN2, CodeLegacyRemoved, typesConfig{}, ""},
		{"2 legacy with decimal=string", 2, typesInput{Mode: "legacy", Decimal: "string"}, nil, phaseNone, stageN, CodeTypesInvalid, typesConfig{}, ""},
		{"3 legacy position (cdc), unset, N", 3, typesInput{}, nil, phaseCDC, stageN, "", legacyConfig, ""},
		{"3 legacy position (snapshot), legacy, N+1", 3, typesInput{Mode: "legacy"}, nil, phaseSnapshot, stageN1, "", legacyConfig, ""},
		{"3 N+2, cdc: refused pointing at row 6", 3, typesInput{}, nil, phaseCDC, stageN2, CodeLegacyRemoved, typesConfig{}, ""},
		{"3 N+2, snapshot: legacy_snapshot_removed", 3, typesInput{}, nil, phaseSnapshot, stageN2, CodeLegacySnapshotRemoved, typesConfig{}, ""},
		{"4 legacy snapshot to strict", 4, typesInput{Mode: "strict"}, nil, phaseSnapshot, stageN, CodeSwitchInSnapshot, typesConfig{}, ""},
		{"4 even with the token", 4, typesInput{Mode: "strict", AcceptChangeFrom: "legacy"}, nil, phaseSnapshot, stageN, CodeSwitchInSnapshot, typesConfig{}, ""},
		{"5 legacy cdc to strict, no token", 5, typesInput{Mode: "strict"}, nil, phaseCDC, stageN, CodeStampMismatch, typesConfig{}, ""},
		{"6 legacy cdc to strict with token", 6, typesInput{Mode: "strict", AcceptChangeFrom: "legacy"}, nil, phaseCDC, stageN, "", strictCfg, "legacy"},
		{"7 strict stamp, unset (snapshot)", 7, typesInput{}, strictStamp, phaseSnapshot, stageN, "", strictCfg, ""},
		{"7 strict stamp, unset (cdc)", 7, typesInput{}, strictStamp, phaseCDC, stageN, "", strictCfg, ""},
		{"7 strict stamp survives a later release", 7, typesInput{}, strictStamp, phaseCDC, stageN2, "", strictCfg, ""},
		{"8 explicit values equal to S", 8, typesInput{Mode: "strict", Decimal: "string", BigintUnsigned: "long"}, strictStamp, phaseCDC, stageN, "", strictCfg, ""},
		{"8 only the mode, equal", 8, typesInput{Mode: "strict"}, strictStamp, phaseSnapshot, stageN, "", strictCfg, ""},
		{"9 differs in snapshot", 9, typesInput{BigintUnsigned: "string"}, strictStamp, phaseSnapshot, stageN, CodeSwitchInSnapshot, typesConfig{}, ""},
		{"9 differs in snapshot, with the token", 9, typesInput{BigintUnsigned: "string", AcceptChangeFrom: "strict/string/long"}, strictStamp, phaseSnapshot, stageN, CodeSwitchInSnapshot, typesConfig{}, ""},
		{"10 differs in cdc, no token", 10, typesInput{BigintUnsigned: "string"}, strictStamp, phaseCDC, stageN, CodeStampMismatch, typesConfig{}, ""},
		{"11 differs in cdc with the stamp's name", 11, typesInput{BigintUnsigned: "string", AcceptChangeFrom: "strict/string/long"}, strictStamp, phaseCDC, stageN, "", cfgOf(strictBigStr), "strict/string/long"},
		{"11 back to legacy until N+2", 11, typesInput{Mode: "legacy", AcceptChangeFrom: "strict/string/long"}, strictStamp, phaseCDC, stageN1, "", legacyConfig, "strict/string/long"},
		{"12 stale token", 12, typesInput{BigintUnsigned: "string", AcceptChangeFrom: "legacy"}, strictStamp, phaseCDC, stageN, CodeStampMismatch, typesConfig{}, ""},
		{"12 a token for another strict stamp", 12, typesInput{BigintUnsigned: "string", AcceptChangeFrom: "strict/double/long"}, strictStamp, phaseCDC, stageN, CodeStampMismatch, typesConfig{}, ""},
		{"unsupported value", 0, typesInput{Mode: "strict", Decimal: "decimal"}, nil, phaseNone, stageN, CodeTypesValueUnsupported, typesConfig{}, ""},
		{"unsupported unsigned value", 0, typesInput{Mode: "strict", BigintUnsigned: "decimal"}, nil, phaseNone, stageN, CodeTypesValueUnsupported, typesConfig{}, ""},
		{"unknown mode", 0, typesInput{Mode: "loose"}, nil, phaseNone, stageN, CodeTypesInvalid, typesConfig{}, ""},
		{"malformed token", 0, typesInput{Mode: "strict", AcceptChangeFrom: "strictish"}, nil, phaseNone, stageN, CodeTypesInvalid, typesConfig{}, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			d, err := resolveTypes(tc.in, tc.stamp, tc.phase, tc.stage)
			if tc.wantCode != "" {
				var coded *Error
				is.True(errors.As(err, &coded))
				is.Equal(coded.Code, tc.wantCode)
				is.True(coded.Fix != "" && coded.ConfigPath != "")
				return
			}
			is.NoErr(err)
			is.Equal(d.cfg, tc.wantCfg)
			is.Equal(d.switchedFrom, tc.wantFrom)
		})
	}

	t.Run("row 1 at N warns", func(t *testing.T) {
		is := is.New(t)
		d, err := resolveTypes(typesInput{}, nil, phaseNone, stageN)
		is.NoErr(err)
		is.True(len(d.warnings) == 1 && strings.Contains(d.warnings[0], "types.mode=strict"))
	})
}

// TestOverflowRemedies hits a BIGINT UNSIGNED overflow in every state of the
// design's overflow table and checks the code, that the remedy it names is
// accepted by the transition table (following it does not hit a refusal), and
// that the cdc remedy is not offered where the restart would refuse it.
func TestOverflowRemedies(t *testing.T) {
	type state struct {
		name      string
		cfg       typesConfig
		openPhase typesPhase
		// emitted, acked: what happened before the overflow
		emitted, acked bool
		wantCode       string
		wantPhase      typesPhase
		// remedy: the settings the message tells the operator to apply, and the
		// position the restart will read (a stamp and a phase).
		remedy      typesInput
		nextStamp   *common.TypesStamp
		nextPhase   typesPhase
		mustMention []string
		mustNot     []string
	}
	legacy, strict := legacyConfig, cfgOf(strictStamp)
	states := []state{
		{
			"strict, no position", strict, phaseNone, false, false, CodeUnsignedOverflow, phaseNone,
			typesInput{Mode: "strict", BigintUnsigned: "string"},
			nil, phaseNone,
			[]string{"types.bigintUnsigned=string"},
			[]string{"acceptChangeFrom"},
		},
		{
			"strict, snapshot phase", strict, phaseSnapshot, false, false, CodeUnsignedOverflow, phaseSnapshot,
			typesInput{},
			nil, phaseNone,
			[]string{"new connector instance"},
			[]string{"acceptChangeFrom"},
		},
		{
			"strict, cdc phase", strict, phaseCDC, false, false, CodeUnsignedOverflow, phaseCDC,
			typesInput{BigintUnsigned: "string", AcceptChangeFrom: "strict/string/long"},
			strictStamp, phaseCDC,
			[]string{"types.acceptChangeFrom=strict/string/long"},
			nil,
		},
		{
			"legacy, phase none", legacy, phaseNone, false, false, CodeUnsignedOverflow, phaseNone,
			typesInput{Mode: "strict", BigintUnsigned: "string"},
			nil, phaseNone,
			[]string{"types.mode=strict", "types.bigintUnsigned=string"},
			[]string{"acceptChangeFrom"},
		},
		{
			"legacy, cdc phase", legacy, phaseCDC, false, false, CodeUnsignedOverflow, phaseCDC,
			typesInput{Mode: "strict", BigintUnsigned: "string", AcceptChangeFrom: "legacy"},
			nil, phaseCDC,
			[]string{"types.mode=strict", "types.acceptChangeFrom=legacy"},
			nil,
		},
		{
			"legacy, snapshot phase", legacy, phaseSnapshot, false, false, CodeUnsignedOverflowLegacySnapshot, phaseSnapshot,
			typesInput{},
			nil, phaseNone,
			[]string{"new connector instance", "types.mode=strict"},
			[]string{"acceptChangeFrom"},
		},
		// A run that began with no position: its first record puts it in the
		// snapshot phase (sticky), and the message adds the row 2 hint.
		{
			"legacy, started with no position, a record emitted", legacy, phaseNone, true, false, CodeUnsignedOverflowLegacySnapshot, phaseSnapshot,
			typesInput{},
			nil, phaseNone,
			[]string{"no record of this connector has been acked"},
			[]string{"acceptChangeFrom"},
		},
		// Snapshot finished, no CDC ack yet: still a snapshot position.
		{
			"legacy, snapshot finished, first CDC record not acked", legacy, phaseSnapshot, true, false, CodeUnsignedOverflowLegacySnapshot, phaseSnapshot,
			typesInput{},
			nil, phaseNone,
			[]string{"restart once"},
			[]string{"acceptChangeFrom"},
		},
		{
			"strict, snapshot finished, first CDC record not acked", strict, phaseSnapshot, true, false, CodeUnsignedOverflow, phaseSnapshot,
			typesInput{},
			nil, phaseNone,
			[]string{"new connector instance", "restart once"},
			[]string{"acceptChangeFrom"},
		},
		// Then a CDC record is acked: the phase moves, and the cdc forms apply.
		{
			"legacy, snapshot phase, then a CDC record acked", legacy, phaseSnapshot, true, true, CodeUnsignedOverflow, phaseCDC,
			typesInput{Mode: "strict", BigintUnsigned: "string", AcceptChangeFrom: "legacy"},
			nil, phaseCDC,
			[]string{"types.acceptChangeFrom=legacy"},
			nil,
		},
		{
			"strict, snapshot phase, then a CDC record acked", strict, phaseSnapshot, true, true, CodeUnsignedOverflow, phaseCDC,
			typesInput{BigintUnsigned: "string", AcceptChangeFrom: "strict/string/long"},
			strictStamp, phaseCDC,
			[]string{"types.acceptChangeFrom=strict/string/long"},
			nil,
		},
	}
	for _, tc := range states {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			st := newTypesState(tc.cfg, tc.openPhase)
			if tc.emitted {
				st.noteEmitted()
			}
			if tc.acked {
				st.noteCDCAck()
			}
			is.Equal(st.currentPhase(), tc.wantPhase)

			err := st.overflowError("t", "c", "a value above 2^63-1")
			is.Equal(err.Code, tc.wantCode)
			for _, s := range tc.mustMention {
				is.True(strings.Contains(err.Fix, s)) // the remedy names it
			}
			for _, s := range tc.mustNot {
				is.True(!strings.Contains(err.Fix, s)) // and does not offer what the restart would refuse
			}

			// The remedy is accepted: the position the restart reads, with the
			// remedy's settings, hits no refusal. The remedy for a snapshot phase
			// is a new connector instance: no position.
			_, rerr := resolveTypes(tc.remedy, tc.nextStamp, tc.nextPhase, stageN)
			is.NoErr(rerr)
		})
	}

	t.Run("the cdc remedy applied in the snapshot phase is refused (the stranded pipeline)", func(t *testing.T) {
		is := is.New(t)
		// legacy, snapshot phase: row 4. strict, snapshot phase: row 9.
		_, err := resolveTypes(typesInput{Mode: "strict", BigintUnsigned: "string", AcceptChangeFrom: "legacy"}, nil, phaseSnapshot, stageN)
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodeSwitchInSnapshot)
		_, err = resolveTypes(typesInput{BigintUnsigned: "string", AcceptChangeFrom: "strict/string/long"}, strictStamp, phaseSnapshot, stageN)
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodeSwitchInSnapshot)
	})
}

// The type stamp, the phase and the overflow remedy come together in the mapper's
// formatting: an overflow is an error in both modes, and a string carries it.
func TestSchemaMapper_UnsignedOverflow(t *testing.T) {
	ctx := context.Background()
	const big = uint64(18446744073709551615)

	for name, types := range map[string]*typesState{"legacy": legacyTypes(), "strict": strictTypes()} {
		t.Run(name+" long halts", func(t *testing.T) {
			is := is.New(t)
			m := newSchemaMapper(types)
			m.table = "t"
			m.colTypes["u"] = &avroNamedType{Name: "u", avroType: avroType{Type: avro.Long, unsignedBigint: true}}
			for _, v := range []any{big, []byte("18446744073709551615"), uint64(1) << 63} {
				_, err := m.formatValue(ctx, "u", v)
				var coded *Error
				is.True(errors.As(err, &coded))
				is.True(strings.HasPrefix(coded.Code, "mysql.types.unsigned_overflow"))
			}
			for _, v := range []any{uint64(0), uint64(1)<<63 - 1, []byte("9223372036854775807"), int64(5)} {
				_, err := m.formatValue(ctx, "u", v)
				is.NoErr(err)
			}
		})
	}

	t.Run("string carries every value", func(t *testing.T) {
		is := is.New(t)
		cfg := typesConfig{Mode: "strict", Decimal: "string", BigintUnsigned: "string"}
		m := newSchemaMapper(newTypesState(cfg, phaseNone))
		m.colTypes["u"] = &avroNamedType{Name: "u", avroType: avroType{Type: avro.String, unsignedBigint: true}}
		for _, c := range []struct {
			in   any
			want string
		}{
			{uint64(0), "0"},
			{uint64(1)<<63 - 1, "9223372036854775807"},
			{uint64(1) << 63, "9223372036854775808"},
			{big, "18446744073709551615"},
			{[]byte("18446744073709551615"), "18446744073709551615"},
			{int64(7), "7"},
		} {
			got, err := m.formatValue(ctx, "u", c.in)
			is.NoErr(err)
			is.Equal(got, c.want)
		}
	})
}

// NULL by mode: legacy keeps the zero value, strict delivers nil, and a nil in a
// NOT NULL column halts in strict.
func TestSchemaMapper_NullHandlingByMode(t *testing.T) {
	ctx := context.Background()
	col := func(typ avro.Type, nullable bool) *avroNamedType {
		return &avroNamedType{Name: "c", avroType: avroType{Type: typ}, nullable: nullable}
	}
	for _, typ := range []avro.Type{avro.Int, avro.Long, avro.String, avro.Bytes, avro.Double, avro.Float, avro.Boolean} {
		t.Run(string(typ), func(t *testing.T) {
			is := is.New(t)

			legacy := newSchemaMapper(legacyTypes())
			legacy.colTypes["c"] = col(typ, false)
			v, err := legacy.formatValue(ctx, "c", nil)
			is.NoErr(err)
			is.True(v != nil) // the zero value of the type

			strict := newSchemaMapper(strictTypes())
			strict.colTypes["c"] = col(typ, true)
			v, err = strict.formatValue(ctx, "c", nil)
			is.NoErr(err)
			is.True(v == nil)

			notNull := newSchemaMapper(strictTypes())
			notNull.colTypes["c"] = col(typ, false)
			_, err = notNull.formatValue(ctx, "c", nil)
			var coded *Error
			is.True(errors.As(err, &coded))
			is.Equal(coded.Code, CodeNullInNotNull)
		})
	}
}

func TestSchemaMapper_DecimalModes(t *testing.T) {
	ctx := context.Background()
	is := is.New(t)

	str := newSchemaMapper(strictTypes())
	str.colTypes["d"] = &avroNamedType{Name: "d", avroType: avroType{Type: avro.String, isDecimal: true}, scale: 2}
	for _, c := range []struct {
		in   any
		want string
	}{{[]byte("-1234.50"), "-1234.50"}, {"0.00", "0.00"}} {
		got, err := str.formatValue(ctx, "d", c.in)
		is.NoErr(err)
		is.Equal(got, c.want)
	}
	_, err := str.formatValue(ctx, "d", float64(1.5))
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodeLossyDecimal)

	for name, types := range map[string]*typesState{
		"legacy":        legacyTypes(),
		"strict double": newTypesState(typesConfig{Mode: "strict", Decimal: "double", BigintUnsigned: "long"}, phaseNone),
	} {
		dbl := newSchemaMapper(types)
		dbl.colTypes["d"] = &avroNamedType{Name: "d", avroType: avroType{Type: avro.Double, isDecimal: true}, scale: 2}
		got, err := dbl.formatValue(ctx, "d", []byte("1.50"))
		is.NoErr(err)
		is.Equal(got, float64(1.5))
		// Text that does not parse halts; it is never passed on raw.
		_, err = dbl.formatValue(ctx, "d", []byte("abc"))
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodeLossyDecimal)
		_ = name
	}
}
