// Copyright 2020 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package schema provides a generic representation of database
// schemas. Note that our goal is not to faithfully represent all
// aspects of the schema, but just the relevant components for
// conversion to Spanner and reporting on the quality of the
// conversion (this motivates us to keep partial information about
// some features we will report on but not use in the conversion
// e.g. default values, check constraints).
//
// The current version supports PostgreSQL. Expect it to grow as we
// support other databases. We might eventually support the Spanner
// schema, and potentially get rid of the ddl package.
package schema

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
)

// Table represents a database table.
type Table struct {
	Name             string
	Schema           string
	ColIds           []string          // List of column Ids (for predictable iteration order e.g. printing).
	ColDefs          map[string]Column // Details of columns.
	ColNameIdMap     map[string]string `json:"-"` // Computed every time just after conv is generated or after any column renaming
	PrimaryKeys      []Key
	ForeignKeys      []ForeignKey
	CheckConstraints []CheckConstraint
	Indexes          []Index
	Id               string
	InheritedFrom            []string `json:",omitempty"` // Direct parent table names (PostgreSQL INHERITS).
	PartitionParent          string   // Parent table name if this is a child partition, empty otherwise.
	DisabledForeignKeys      []string `json:",omitempty"` // Names of source foreign keys skipped because they were disabled.
	DisabledCheckConstraints []string `json:",omitempty"` // Names of source check constraints skipped because they were disabled.
	DisabledIndexes          []string `json:",omitempty"` // Names of source indexes skipped because they were disabled or unusable.
	// Temporal is set when the table is a source temporal table, or the
	// history table of one. Spanner has no temporal tables, so it is only
	// reported.
	Temporal *TemporalTable `json:",omitempty"`
}

// TemporalTable describes the temporal behavior of a source table that is not
// migrated: its periods (SQL Server SYSTEM_TIME, Oracle PERIOD FOR), and for a
// SQL Server system-versioned table, the history table that keeps old rows.
type TemporalTable struct {
	Periods      []TemporalPeriod `json:",omitempty"`
	HistoryTable string           `json:",omitempty"` // History table of a system-versioned table.
	// HistoryOf is set on a history table: the system-versioned table whose
	// old rows it keeps.
	HistoryOf string `json:",omitempty"`
}

// TemporalPeriod is a source period: a pair of start and end columns that the
// source database maintains (SQL Server) or queries by (Oracle).
type TemporalPeriod struct {
	Name        string `json:",omitempty"` // e.g. SYSTEM_TIME.
	StartColumn string `json:",omitempty"`
	EndColumn   string `json:",omitempty"`
	// CheckConstraint is the check constraint the source database created
	// for the period (Oracle). It refers to the period, which is not
	// migrated, so it is dropped instead of reported as a failed constraint.
	CheckConstraint string `json:",omitempty"`
}

// Column represents a database column.
// TODO: add support for foreign keys.
type Column struct {
	Name            string
	Type            Type
	NotNull         bool
	Ignored         Ignored
	Id              string
	AutoGen         ddl.AutoGenCol
	DefaultValue    ddl.DefaultValue
	GeneratedColumn ddl.GeneratedColumn
	// IdentitySeed and IdentityIncrement are the source's identity start value
	// and step, when the source reports them. IdentityNextValue is the value the
	// source would generate next, for sources that keep no start value (MySQL
	// AUTO_INCREMENT). Spanner identity columns keep none of them.
	IdentitySeed      string `json:",omitempty"`
	IdentityIncrement string `json:",omitempty"`
	IdentityNextValue string `json:",omitempty"`
	// Collation is the source collation of the column when it changes how the
	// column's values compare or sort (e.g. a case-insensitive collation).
	// Spanner has no column collation and compares strings by their bytes, so
	// the collation is not migrated and is reported. Empty otherwise.
	Collation string `json:",omitempty"`
	// MaskingFunction is the source dynamic data masking function of the
	// column (e.g. default()). Spanner has no column masking, so it is not
	// migrated and is reported. Empty if the column is not masked.
	MaskingFunction string `json:",omitempty"`
	// SequenceTrigger is the name of an enabled source BEFORE INSERT trigger
	// that populates this column from a sequence (e.g. Oracle SEQUENCE + trigger).
	// Triggers are not migrated, so a leading primary key column populated this
	// way is flagged as a Spanner write-hotspot risk.
	SequenceTrigger string `json:",omitempty"`
	// UnmigratedSequence is the name of a source sequence referenced by the
	// column's DEFAULT expression when the sequence could not be migrated to a
	// Spanner sequence (for example because the column does not map to INT64).
	UnmigratedSequence string `json:",omitempty"`
	// IsRangePartitionKey reports whether this column is part of a source RANGE
	// partition key (including Oracle INTERVAL partitioning). When mapped to a
	// Spanner TIMESTAMP column, SMT suggests considering a Spanner Row Deletion
	// Policy (TTL).
	IsRangePartitionKey bool `json:",omitempty"`
}

// ForeignKey represents a foreign key.
// Note that the fields onDelete and onUpdate describe actions
// for when keys are deleted or updated. Different source databases
// support different actions. For example, mysql supports RESTRICT,
// CASCADE, SET NULL, NO ACTION, and SET DEFAULT
// (see https://dev.mysql.com/doc/refman/5.6/en/create-table-foreign-keys.html).
type ForeignKey struct {
	Name             string
	ColIds           []string
	ColumnNames      []string `json:"-"`
	ReferTableId     string
	ReferTableName   string   `json:"-"`
	ReferColumnIds   []string // len(ReferColumnIds) must be same as len(ColIds)
	ReferColumnNames []string `json:"-"`
	OnDelete         string
	OnUpdate         string
	IsDeferrable     bool `json:",omitempty"`
	Id               string
}

// CheckConstraints represents a check constraint defined in the schema.
type CheckConstraint struct {
	Name   string
	Expr   string
	ExprId string
	Id     string
}

// Key respresents a primary key or index key.
type Key struct {
	ColId string
	Desc  bool // By default, order is ASC. Set to true to specifiy DESC.
	Order int
}

// Index represents a database index.
// The only way we represent unique constraints is via indexes. All source database
// unique constraints will be transformed into this representation, including:
// i) A column level constraint (as part of a CREATE TABLE statement)
// ii) A table level constraint (as part of a CREATE TABLE statement)
// iii) An index (as part of a CREATE TABLE statement)
// iv) Added via an ALTER TABLE constraint (changing column constraints, table constraints or index definitions)
// v) Added via a CREATE UNIQUE INDEX statement (which internally maps to an alter table statement).
// We use this single representation of unique constraints to simplify their processing and avoid having
// to handle lots of cases for the same concept. Our choice of an index representation for unique is largely
// motivated by the fact that databases typically implement UNIQUE via an index.
type Index struct {
	Name            string
	Unique          bool
	Keys            []Key
	Id              string
	StoredColumnIds []string
}

// Type represents the type of a column.
type Type struct {
	Name        string
	Mods        []int64 // List of modifiers (aka type parameters e.g. varchar(8) or numeric(6, 4).
	ArrayBounds []int64 // Empty for scalar types.
}

// Ignored represents column properties/constraints that are not
// represented. We drop the details, but retain presence/absence for
// reporting purposes.
type Ignored struct {
	Check         bool
	Identity      bool
	Default       bool
	Exclusion     bool
	ForeignKey    bool
	AutoIncrement bool
}

// Print converts ty to a string suitable for printing.
func (ty Type) Print() string {
	s := ty.Name
	if len(ty.Mods) > 0 {
		var l []string
		for _, x := range ty.Mods {
			l = append(l, strconv.FormatInt(x, 10))
		}
		s = fmt.Sprintf("%s(%s)", s, strings.Join(l, ","))
	}
	if len(ty.ArrayBounds) > 0 {
		l := []string{s}
		for _, x := range ty.ArrayBounds {
			if x == -1 {
				l = append(l, "[]")
			} else {
				l = append(l, fmt.Sprintf("[%d]", x))
			}
		}
		s = strings.Join(l, "")
	}
	return s
}

func MakeType() Type {
	return Type{
		Name:        "",
		Mods:        []int64{},
		ArrayBounds: []int64{},
	}
}
