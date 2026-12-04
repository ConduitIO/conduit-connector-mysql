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
	"fmt"
	"strings"
	"sync"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
)

// This file is the type configuration of the source: the settings, how they are
// resolved against the type stamp in the position (the Transition table of
// ConduitIO/conduit docs/design-documents/20261012-mysql-type-semantics.md), and
// the state the schema mapper reads. The row numbers in comments are that
// table's.

// releaseStage is where this build is in the legacy lifecycle: N is the release
// that introduced types.mode, N1 and N2 the next two. It is a variable so tests
// can run every stage; a release sets it with the release train.
type releaseStage int

const (
	stageN releaseStage = iota
	stageN1
	stageN2
)

// typesRelease is the stage of this build.
var typesRelease = stageN

// legacyRemoval names when legacy mode goes away, for the warnings. The date is
// taken from the release train when N is cut (design, What legacy is).
const legacyRemoval = "legacy types mode is removed two releases after the one that introduced types.mode " +
	"(release N+2; the date is set when N is cut)"

// typesPhase is where the position the next Open will read is: none, snapshot
// (a snapshot_position, including a finished snapshot whose first change event
// was not acked), or cdc (a cdc_position).
type typesPhase int

const (
	phaseNone typesPhase = iota
	phaseSnapshot
	phaseCDC
)

const (
	phaseNameSnapshot = "snapshot"
	phaseNameCDC      = "cdc"
	settingBigint     = "types.bigintUnsigned"
	valueDecimal      = "decimal"
)

func (p typesPhase) String() string {
	switch p {
	case phaseSnapshot:
		return phaseNameSnapshot
	case phaseCDC:
		return phaseNameCDC
	default:
		return "none"
	}
}

// phaseOf is the phase of a persisted position.
func phaseOf(pos common.Position) typesPhase {
	switch {
	case pos.CdcPosition != nil:
		return phaseCDC
	case pos.SnapshotPosition != nil:
		return phaseSnapshot
	default:
		return phaseNone
	}
}

// typesInput is what the operator set: "" is unset.
type typesInput struct {
	Mode             string
	Decimal          string
	BigintUnsigned   string
	AcceptChangeFrom string
}

// typesConfig is the resolved configuration.
type typesConfig struct {
	Mode           string
	Decimal        string
	BigintUnsigned string
}

func (c typesConfig) strict() bool { return c.Mode == common.TypesModeStrict }

// stamp is the stamp positions carry: nil for legacy, which is never stamped.
func (c typesConfig) stamp() *common.TypesStamp {
	if !c.strict() {
		return nil
	}
	return &common.TypesStamp{Mode: c.Mode, Decimal: c.Decimal, BigintUnsigned: c.BigintUnsigned}
}

func (c typesConfig) String() string { return c.stamp().Name() }

var legacyConfig = typesConfig{
	Mode: common.TypesModeLegacy, Decimal: common.TypesDecimalDouble, BigintUnsigned: common.TypesBigintLong,
}

// validateTypesInput checks the values, which need no position.
func validateTypesInput(in typesInput) error {
	for _, v := range []struct{ name, value string }{
		{"types.decimal", in.Decimal}, {settingBigint, in.BigintUnsigned},
	} {
		if v.value == valueDecimal {
			return newError(ErrTypesValueUnsupported, CodeTypesValueUnsupported, v.name,
				"use \"string\" (or, for types.decimal, \"double\"); the Avro decimal logical type is not offered in this release",
				"%s=decimal is not available in this release", v.name)
		}
	}
	switch in.Mode {
	case "", common.TypesModeStrict, common.TypesModeLegacy:
	default:
		return newError(ErrTypesInvalid, CodeTypesInvalid, "types.mode", "use strict or legacy",
			"types.mode %q is not strict or legacy", in.Mode)
	}
	switch in.Decimal {
	case "", common.TypesDecimalString, common.TypesDecimalDouble:
	default:
		return newError(ErrTypesInvalid, CodeTypesInvalid, "types.decimal", "use string or double",
			"types.decimal %q is not string or double", in.Decimal)
	}
	switch in.BigintUnsigned {
	case "", common.TypesBigintLong, common.TypesBigintString:
	default:
		return newError(ErrTypesInvalid, CodeTypesInvalid, settingBigint, "use long or string",
			"types.bigintUnsigned %q is not long or string", in.BigintUnsigned)
	}
	if in.AcceptChangeFrom != "" {
		if _, err := common.ParseTypesStampName(in.AcceptChangeFrom); err != nil {
			return newError(ErrTypesInvalid, CodeTypesInvalid, "types.acceptChangeFrom",
				"name the stamp being replaced exactly as the refusal prints it, for example \"legacy\" or \"strict/string/long\"",
				"%v", err)
		}
	}
	return nil
}

// typesDecision is the outcome of resolving the settings against the position.
type typesDecision struct {
	cfg typesConfig
	// switchedFrom is the name of the stamp being replaced when the position's
	// stamp differs and the operator accepted it (rows 6 and 11); "" otherwise.
	switchedFrom string
	// warnings are logged once at Open.
	warnings []string
}

// resolveTypes applies the Transition table. stamp is the position's stamp (nil
// for a legacy position, and for no position), phase where the position is.
//
// Invariant 6: the configuration a pipeline runs under is either named in its
// position or chosen explicitly. Nothing here infers a mode from "there is no
// position", and a configuration that differs from the stamp needs the
// operator's token, so record shapes never change silently mid-stream.
//
// guard: types-transition-table tests=TestResolveTypes_TransitionTable
func resolveTypes(in typesInput, stamp *common.TypesStamp, phase typesPhase, stage releaseStage) (typesDecision, error) {
	if err := validateTypesInput(in); err != nil {
		return typesDecision{}, err
	}

	if stamp == nil {
		if phase == phaseNone {
			return resolveNoPosition(in, stage)
		}
		return resolveLegacyPosition(in, phase, stage)
	}
	return resolveStrictPosition(in, stamp, phase)
}

// resolveNoPosition is rows 1 and 2.
func resolveNoPosition(in typesInput, stage releaseStage) (typesDecision, error) {
	if in.Mode == "" {
		if in.Decimal != "" || in.BigintUnsigned != "" || in.AcceptChangeFrom != "" {
			return typesDecision{}, newError(ErrTypesInvalid, CodeTypesInvalid, "types.mode",
				"set types.mode=strict (or legacy) next to the other types.* settings",
				"a types.* setting is set but types.mode is not")
		}
		if stage >= stageN1 {
			return typesDecision{}, newError(ErrTypesModeRequired, CodeTypesModeRequired, "types.mode",
				"set types.mode=strict",
				"the pipeline has no position and types.mode is not set; the source no longer picks a mode for it")
		}
		return typesDecision{cfg: legacyConfig, warnings: []string{
			"types.mode is not set and the pipeline has no position: running in legacy mode. Set types.mode=strict",
		}}, nil
	}
	return resolveExplicit(in, stage)
}

// resolveExplicit builds the configuration from explicit settings alone, for a
// pipeline with nothing to be consistent with.
func resolveExplicit(in typesInput, stage releaseStage) (typesDecision, error) {
	cfg, err := explicitConfig(in)
	if err != nil {
		return typesDecision{}, err
	}
	if !cfg.strict() && stage >= stageN2 {
		return typesDecision{}, newError(ErrLegacyRemoved, CodeLegacyRemoved, "types.mode",
			"set types.mode=strict", "types.mode=legacy has been removed")
	}
	d := typesDecision{cfg: cfg}
	if cfg.Decimal == common.TypesDecimalDouble && cfg.strict() {
		d.warnings = append(d.warnings, "types.decimal=double: DECIMAL columns are emitted as double and lose digits beyond about 15 significant digits")
	}
	return d, nil
}

// explicitConfig fills the unset settings of an explicit mode with their defaults
// and rejects what legacy mode cannot take.
func explicitConfig(in typesInput) (typesConfig, error) {
	if in.Mode == common.TypesModeLegacy {
		if (in.Decimal != "" && in.Decimal != common.TypesDecimalDouble) ||
			(in.BigintUnsigned != "" && in.BigintUnsigned != common.TypesBigintLong) {
			return typesConfig{}, newError(ErrTypesInvalid, CodeTypesInvalid, "types.mode",
				"legacy fixes types.decimal=double and types.bigintUnsigned=long; remove the setting or use types.mode=strict",
				"types.decimal and types.bigintUnsigned cannot be changed in legacy mode")
		}
		return legacyConfig, nil
	}
	cfg := typesConfig{Mode: common.TypesModeStrict, Decimal: common.TypesDecimalString, BigintUnsigned: common.TypesBigintLong}
	if in.Decimal != "" {
		cfg.Decimal = in.Decimal
	}
	if in.BigintUnsigned != "" {
		cfg.BigintUnsigned = in.BigintUnsigned
	}
	return cfg, nil
}

// resolveLegacyPosition is rows 3 to 6: the position has no stamp, so it is a
// legacy position in the snapshot or cdc phase.
func resolveLegacyPosition(in typesInput, phase typesPhase, stage releaseStage) (typesDecision, error) {
	if in.Mode != common.TypesModeStrict {
		return resolveLegacyStays(in, phase, stage)
	}

	cfg, err := explicitConfig(in)
	if err != nil {
		return typesDecision{}, err
	}
	if phase == phaseSnapshot { // row 4
		return typesDecision{}, newError(ErrSwitchInSnapshot, CodeSwitchInSnapshot, "types.mode",
			"let the snapshot finish and one change event be acked, then switch with types.acceptChangeFrom=legacy; or create a "+
				"new connector instance with types.mode=strict (the snapshot runs again; downstream sees duplicates)",
			"the position is a legacy position still in its snapshot phase; switching types.mode now would mix two schemas inside one table scan")
	}
	if in.AcceptChangeFrom != common.TypesModeLegacy { // row 5
		return typesDecision{}, newError(ErrStampMismatch, CodeStampMismatch, "types.acceptChangeFrom",
			"to switch this pipeline to "+cfg.String()+", stop it, make destinations and consumers ready for the new schema "+
				"version, and set types.acceptChangeFrom=legacy; leave it until a record under the new stamp has been acked",
			"the position was written in legacy mode and the configuration is %s", cfg)
	}
	return typesDecision{cfg: cfg, switchedFrom: common.TypesModeLegacy}, nil // row 6
}

// resolveLegacyStays is row 3: a legacy position, and the operator did not ask for
// strict.
func resolveLegacyStays(in typesInput, phase typesPhase, stage releaseStage) (typesDecision, error) {
	// Settings other than the mode cannot go with legacy.
	if _, err := explicitConfig(typesInput{Mode: common.TypesModeLegacy, Decimal: in.Decimal, BigintUnsigned: in.BigintUnsigned}); err != nil {
		return typesDecision{}, err
	}
	if in.Mode == "" && (in.Decimal != "" || in.BigintUnsigned != "") {
		return typesDecision{}, newError(ErrTypesInvalid, CodeTypesInvalid, "types.mode",
			"set types.mode=strict with types.acceptChangeFrom=legacy to switch, or remove the setting",
			"the position is a legacy position and legacy fixes types.decimal and types.bigintUnsigned")
	}
	if stage >= stageN2 {
		if phase == phaseSnapshot {
			return typesDecision{}, newError(ErrLegacySnapshotRemoved, CodeLegacySnapshotRemoved, "types.mode",
				"create a new connector instance with types.mode=strict (the snapshot runs again; downstream sees duplicates)",
				"legacy mode has been removed and the position is a legacy position still in its snapshot phase")
		}
		return typesDecision{}, newError(ErrLegacyRemoved, CodeLegacyRemoved, "types.mode",
			"set types.mode=strict and types.acceptChangeFrom=legacy",
			"legacy mode has been removed and the position is a legacy position")
	}
	return typesDecision{cfg: legacyConfig}, nil
}

// resolveStrictPosition is rows 7 to 12: the position carries stamp S.
func resolveStrictPosition(in typesInput, s *common.TypesStamp, phase typesPhase) (typesDecision, error) {
	stamped := typesConfig{Mode: s.Mode, Decimal: s.Decimal, BigintUnsigned: s.BigintUnsigned}

	// Unset settings are filled from the stamp, so a default that changes between
	// releases never causes a mismatch by itself.
	want := stamped
	switch in.Mode {
	case common.TypesModeLegacy:
		cfg, err := explicitConfig(in)
		if err != nil {
			return typesDecision{}, err
		}
		want = cfg
	default:
		if in.Decimal != "" {
			want.Decimal = in.Decimal
		}
		if in.BigintUnsigned != "" {
			want.BigintUnsigned = in.BigintUnsigned
		}
	}

	if want == stamped { // rows 7 and 8
		d := typesDecision{cfg: stamped}
		if stamped.Decimal == common.TypesDecimalDouble {
			d.warnings = append(d.warnings, "types.decimal=double: DECIMAL columns are emitted as double and lose digits beyond about 15 significant digits")
		}
		return d, nil
	}
	if phase == phaseSnapshot { // row 9
		return typesDecision{}, newError(ErrSwitchInSnapshot, CodeSwitchInSnapshot, "types.mode",
			"set the configuration back to "+stamped.String()+", or create a new connector instance (the snapshot runs again; downstream sees duplicates)",
			"the position is stamped %s and still in its snapshot phase, and the configuration is %s; switching now would mix two schemas inside one table scan",
			stamped, want)
	}
	switch in.AcceptChangeFrom {
	case stamped.String(): // row 11
		d := typesDecision{cfg: want, switchedFrom: stamped.String()}
		if !want.strict() {
			d.warnings = append(d.warnings, "switching back to legacy mode: "+legacyRemoval)
		}
		return d, nil
	case "": // row 10
		return typesDecision{}, newError(ErrStampMismatch, CodeStampMismatch, "types.acceptChangeFrom",
			"to switch to "+want.String()+", make destinations and consumers ready for the new schema version and set "+
				"types.acceptChangeFrom="+stamped.String()+"; leave it until a record under the new stamp has been acked. "+
				"Otherwise set the configuration back to "+stamped.String(),
			"the position is stamped %s and the configuration is %s", stamped, want)
	default: // row 12
		return typesDecision{}, newError(ErrStampMismatch, CodeStampMismatch, "types.acceptChangeFrom",
			"types.acceptChangeFrom names "+in.AcceptChangeFrom+", but the position is stamped "+stamped.String()+
				"; set it to "+stamped.String()+" to accept the change, or remove it",
			"the position is stamped %s, the configuration is %s, and types.acceptChangeFrom is stale", stamped, want)
	}
}

// typesState is what the schema mapper and the iterators read: the resolved
// configuration, the sticky phase, and the nullability of the captured tables'
// columns.
type typesState struct {
	cfg typesConfig

	// loadNullable reads the nullability of a table's columns from
	// information_schema. nil in tests that have no database, where every column
	// is nullable in strict mode.
	loadNullable func(ctx context.Context, table string) (map[string]bool, error)

	// openPhase is the phase of the position read at Open.
	openPhase typesPhase

	mu    sync.Mutex
	phase typesPhase
	// nullable caches, per table, the columns it was read for and the answer.
	nullable map[string]nullableEntry
}

type nullableEntry struct {
	cols string
	by   map[string]bool
}

func newTypesState(cfg typesConfig, phase typesPhase) *typesState {
	return &typesState{cfg: cfg, phase: phase, openPhase: phase}
}

// legacyTypes is a state for code and tests that run in legacy mode.
func legacyTypes() *typesState { return newTypesState(legacyConfig, phaseNone) }

// strictTypes is a state for tests that run in strict mode with the defaults.
func strictTypes() *typesState {
	return newTypesState(typesConfig{
		Mode: common.TypesModeStrict, Decimal: common.TypesDecimalString, BigintUnsigned: common.TypesBigintLong,
	}, phaseNone)
}

// currentPhase is the phase, which is sticky: it is the phase of the position
// read at Open, raised only by what the connector has seen, never lowered.
func (t *typesState) currentPhase() typesPhase {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.phase
}

// noteEmitted records that a record left the source. A run that started with no
// position is in the snapshot phase from its first record until a change event
// is acked: the last persisted position is then still a snapshot position, or
// none.
func (t *typesState) noteEmitted() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.phase == phaseNone {
		t.phase = phaseSnapshot
	}
}

// noteCDCAck records the ack of a record whose position is a cdc_position. A
// position is persisted no earlier than its ack, so only now can a restart read a
// cdc position.
func (t *typesState) noteCDCAck() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.phase = phaseCDC
}

// columnNullability returns which of the table's columns may hold NULL, keyed by
// lowercase name. It is read once per table definition: the cache is keyed by the
// column list, so a DDL that changes it is re-read. A column the server returns
// no row for is an error, never NOT NULL or nullable by assumption, because
// either guess is the coercion this exists to remove.
func (t *typesState) columnNullability(ctx context.Context, table string, cols []string) (map[string]bool, error) {
	key := strings.ToLower(strings.Join(cols, "\x00"))
	t.mu.Lock()
	if e, ok := t.nullable[table]; ok && e.cols == key {
		t.mu.Unlock()
		return e.by, nil
	}
	t.mu.Unlock()

	if t.loadNullable == nil {
		return nil, nil //nolint:nilnil // no database: callers treat every column as nullable
	}
	by, err := t.loadNullable(ctx, table)
	if err != nil {
		return nil, newError(ErrNullabilityUnavailable, CodeNullabilityUnavailable, "tables",
			"grant the connector's user SELECT on the table (information_schema only shows columns the user has a privilege on), "+
				"and check that the table exists",
			"cannot read the nullability of the columns of table %q: %v", table, err)
	}
	for _, c := range cols {
		if _, ok := by[strings.ToLower(c)]; !ok {
			return nil, newError(ErrNullabilityUnavailable, CodeNullabilityUnavailable, "tables",
				"grant the connector's user SELECT on the table (information_schema only shows columns the user has a privilege on)",
				"information_schema has no row for column %q of table %q, so its nullability is unknown", c, table)
		}
	}
	t.mu.Lock()
	if t.nullable == nil {
		t.nullable = make(map[string]nullableEntry)
	}
	t.nullable[table] = nullableEntry{cols: key, by: by}
	t.mu.Unlock()
	return by, nil
}

// stampOf is the stamp positions carry: nil for legacy and for a nil state.
func (t *typesState) stampOf() *common.TypesStamp {
	if t == nil {
		return nil
	}
	return t.cfg.stamp()
}

// String is for logs.
func (t *typesState) String() string { return fmt.Sprintf("types %s", t.cfg) }

// overflowError is a BIGINT UNSIGNED value above 2^63-1 (or another value the
// column's Avro type cannot hold). The error code and the remedy depend on where
// the pipeline is, because a remedy the next Open refuses strands the pipeline:
// the table is the design's "What legacy is" table, keyed on the sticky phase,
// which is what the next Open will read.
//
// Invariant 6: the source stops, with the table, the column and a remedy that the
// transition table accepts. It never skips, truncates or wraps the value.
//
// guard: unsigned-overflow-halts tests=TestOverflowRemedies|TestSchemaMapper_UnsignedOverflow
func (t *typesState) overflowError(table, column, what string) *Error {
	phase := t.currentPhase()
	code, sentinel := CodeUnsignedOverflow, ErrUnsignedOverflow
	var fix string

	const restartHint = " If a change event was acked since the last start, restart once: the next error names the cdc remedy."
	const noAckHint = " If no record of this connector has been acked, it still has no position: set the change in the configuration and restart."
	switch {
	case t.cfg.strict() && phase == phaseNone:
		fix = "set types.bigintUnsigned=string for this connector"
	case t.cfg.strict() && phase == phaseSnapshot:
		fix = "the position is in its snapshot phase, which cannot be switched in place: create a new connector instance with " +
			"types.bigintUnsigned=string (the snapshot runs again; downstream sees duplicates), or exclude the table, or fix the " +
			"offending rows." + restartHint
	case t.cfg.strict():
		fix = "set types.bigintUnsigned=string and types.acceptChangeFrom=" + t.cfg.String() +
			"; leave the token until a record under the new stamp has been acked"
	case phase == phaseNone:
		fix = "set types.mode=strict and types.bigintUnsigned=string for this connector"
	case phase == phaseCDC:
		fix = "set types.mode=strict, types.bigintUnsigned=string and types.acceptChangeFrom=legacy for this connector; leave the " +
			"token until a record under the new stamp has been acked"
	default: // legacy, snapshot phase
		code, sentinel = CodeUnsignedOverflowLegacySnapshot, ErrUnsignedOverflow
		fix = "legacy mode cannot be switched in place during the snapshot phase: create a new connector instance with " +
			"types.mode=strict and types.bigintUnsigned=string (the snapshot runs again; downstream sees duplicates), or " +
			"exclude the table, or fix the offending rows."
		if t.openPhase == phaseNone {
			fix += noAckHint
		}
		fix += restartHint
	}
	if t.cfg.strict() && phase == phaseSnapshot && t.openPhase == phaseNone {
		fix += noAckHint
	}

	return newError(sentinel, code, settingBigint, fix,
		"column %s.%s holds %s; the source stopped instead of emitting a wrong value", table, column, what)
}

func (s *schemaMapper) overflowError(column, what string) *Error {
	return s.types.overflowError(s.table, column, what)
}
