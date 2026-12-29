// Copyright 2022 Google LLC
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

package oracle

import (
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
)

func TestToSpannerType(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	td := ToDdlImpl{}
	tests := []struct {
		name     string
		srcType  string
		spType   string
		isPk     bool
		expected ddl.Type
		dialect  string
	}{
		{"VARCHAR2 - Default", "VARCHAR2", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"VARCHAR2 - PG PK", "VARCHAR2", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"VARCHAR2 - Alt (ddl.Bytes)", "VARCHAR2", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"VARCHAR - Default", "VARCHAR", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"VARCHAR - PG PK", "VARCHAR", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"VARCHAR - Alt (ddl.Bytes)", "VARCHAR", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"CHAR - Default", "CHAR", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"CHAR - PG PK", "CHAR", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"CHAR - Alt (ddl.Bytes)", "CHAR", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"CHARACTER - Default", "CHARACTER", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"CHARACTER - PG PK", "CHARACTER", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"CHARACTER - Alt (ddl.Bytes)", "CHARACTER", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NVARCHAR2 - Default", "NVARCHAR2", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NVARCHAR2 - PG PK", "NVARCHAR2", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NVARCHAR2 - Alt (ddl.Bytes)", "NVARCHAR2", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NCHAR - Default", "NCHAR", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NCHAR - PG PK", "NCHAR", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NCHAR - Alt (ddl.Bytes)", "NCHAR", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NCHAR VARYING - Default", "NCHAR VARYING", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NCHAR VARYING - PG PK", "NCHAR VARYING", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NCHAR VARYING - Alt (ddl.Bytes)", "NCHAR VARYING", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NATIONAL CHARACTER - Default", "NATIONAL CHARACTER", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NATIONAL CHARACTER - PG PK", "NATIONAL CHARACTER", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NATIONAL CHARACTER - Alt (ddl.Bytes)", "NATIONAL CHARACTER", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NATIONAL CHAR - Default", "NATIONAL CHAR", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NATIONAL CHAR - PG PK", "NATIONAL CHAR", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NATIONAL CHAR - Alt (ddl.Bytes)", "NATIONAL CHAR", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NATIONAL CHARACTER VARYING - Default", "NATIONAL CHARACTER VARYING", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NATIONAL CHARACTER VARYING - PG PK", "NATIONAL CHARACTER VARYING", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NATIONAL CHARACTER VARYING - Alt (ddl.Bytes)", "NATIONAL CHARACTER VARYING", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NATIONAL CHAR VARYING - Default", "NATIONAL CHAR VARYING", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NATIONAL CHAR VARYING - PG PK", "NATIONAL CHAR VARYING", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NATIONAL CHAR VARYING - Alt (ddl.Bytes)", "NATIONAL CHAR VARYING", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NUMBER - Default", "NUMBER", "", false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"NUMBER - PG PK", "NUMBER", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NUMBER - Alt (ddl.Float64)", "NUMBER", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"NUMBER - Alt (ddl.String)", "NUMBER", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NUMBER - Alt (ddl.Int64)", "NUMBER", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"NUMERIC - Default", "NUMERIC", "", false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"NUMERIC - PG PK", "NUMERIC", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NUMERIC - Alt (ddl.Float64)", "NUMERIC", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"NUMERIC - Alt (ddl.String)", "NUMERIC", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NUMERIC - Alt (ddl.Int64)", "NUMERIC", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"DECIMAL - Default", "DECIMAL", "", false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"DECIMAL - PG PK", "DECIMAL", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"DECIMAL - Alt (ddl.Float64)", "DECIMAL", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"DECIMAL - Alt (ddl.String)", "DECIMAL", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"DECIMAL - Alt (ddl.Int64)", "DECIMAL", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"DEC - Default", "DEC", "", false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"DEC - PG PK", "DEC", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"DEC - Alt (ddl.Float64)", "DEC", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"DEC - Alt (ddl.String)", "DEC", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"DEC - Alt (ddl.Int64)", "DEC", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"FLOAT - Default", "FLOAT", "", false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"FLOAT - PG PK", "FLOAT", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"FLOAT - Alt (ddl.Float64)", "FLOAT", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"FLOAT - Alt (ddl.String)", "FLOAT", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"FLOAT - Alt (ddl.Int64)", "FLOAT", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"DOUBLE PRECISION - Default", "DOUBLE PRECISION", "", false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"DOUBLE PRECISION - PK", "DOUBLE PRECISION", "", true, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"DOUBLE PRECISION - PG PK", "DOUBLE PRECISION", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"DOUBLE PRECISION - Alt (ddl.Numeric)", "DOUBLE PRECISION", ddl.Numeric, false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"DOUBLE PRECISION - Alt (ddl.String)", "DOUBLE PRECISION", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"DOUBLE PRECISION - Alt (ddl.Int64)", "DOUBLE PRECISION", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"REAL - Default", "REAL", "", false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"REAL - PK", "REAL", "", true, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"REAL - PG PK", "REAL", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"REAL - Alt (ddl.String)", "REAL", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"REAL - Alt (ddl.Numeric)", "REAL", ddl.Numeric, false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"REAL - Alt (ddl.Int64)", "REAL", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"BINARY_FLOAT - Default", "BINARY_FLOAT", "", false, ddl.Type{Name: ddl.Float32}, constants.DIALECT_GOOGLESQL},
		{"BINARY_FLOAT - PK", "BINARY_FLOAT", "", true, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"BINARY_FLOAT - PG PK", "BINARY_FLOAT", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"BINARY_FLOAT - Alt (ddl.Float64)", "BINARY_FLOAT", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"BINARY_FLOAT - Alt (ddl.String)", "BINARY_FLOAT", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"BINARY_FLOAT - Alt (ddl.Numeric)", "BINARY_FLOAT", ddl.Numeric, false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"BINARY_FLOAT - Alt (ddl.Int64)", "BINARY_FLOAT", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"BINARY_DOUBLE - Default", "BINARY_DOUBLE", "", false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"BINARY_DOUBLE - PK", "BINARY_DOUBLE", "", true, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"BINARY_DOUBLE - PG PK", "BINARY_DOUBLE", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"BINARY_DOUBLE - Alt (ddl.String)", "BINARY_DOUBLE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"BINARY_DOUBLE - Alt (ddl.Numeric)", "BINARY_DOUBLE", ddl.Numeric, false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"BINARY_DOUBLE - Alt (ddl.Int64)", "BINARY_DOUBLE", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"INTEGER - Default", "INTEGER", "", false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"INTEGER - PG PK", "INTEGER", "", true, ddl.Type{Name: ddl.Int64}, constants.DIALECT_POSTGRESQL},
		{"INTEGER - Alt (ddl.Numeric)", "INTEGER", ddl.Numeric, false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"INTEGER - Alt (ddl.String)", "INTEGER", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"INTEGER - Alt (ddl.Float64)", "INTEGER", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"INT - Default", "INT", "", false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"INT - PG PK", "INT", "", true, ddl.Type{Name: ddl.Int64}, constants.DIALECT_POSTGRESQL},
		{"INT - Alt (ddl.Numeric)", "INT", ddl.Numeric, false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"INT - Alt (ddl.String)", "INT", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"INT - Alt (ddl.Float64)", "INT", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"SMALLINT - Default", "SMALLINT", "", false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"SMALLINT - PG PK", "SMALLINT", "", true, ddl.Type{Name: ddl.Int64}, constants.DIALECT_POSTGRESQL},
		{"SMALLINT - Alt (ddl.Numeric)", "SMALLINT", ddl.Numeric, false, ddl.Type{Name: ddl.Numeric}, constants.DIALECT_GOOGLESQL},
		{"SMALLINT - Alt (ddl.String)", "SMALLINT", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SMALLINT - Alt (ddl.Float64)", "SMALLINT", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"DATE - Default", "DATE", "", false, ddl.Type{Name: ddl.Timestamp}, constants.DIALECT_GOOGLESQL},
		{"DATE - PG PK", "DATE", "", true, ddl.Type{Name: ddl.Timestamp}, constants.DIALECT_POSTGRESQL},
		{"DATE - Alt (ddl.Date)", "DATE", ddl.Date, false, ddl.Type{Name: ddl.Date}, constants.DIALECT_GOOGLESQL},
		{"DATE - Alt (ddl.String)", "DATE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"DATE - Alt (ddl.Int64)", "DATE", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP - Default", "TIMESTAMP", "", false, ddl.Type{Name: ddl.Timestamp}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP - PG PK", "TIMESTAMP", "", true, ddl.Type{Name: ddl.Timestamp}, constants.DIALECT_POSTGRESQL},
		{"TIMESTAMP - Alt (ddl.String)", "TIMESTAMP", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP - Alt (ddl.Int64)", "TIMESTAMP", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP WITH TIME ZONE - Default", "TIMESTAMP WITH TIME ZONE", "", false, ddl.Type{Name: ddl.Timestamp}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP WITH TIME ZONE - PG PK", "TIMESTAMP WITH TIME ZONE", "", true, ddl.Type{Name: ddl.Timestamp}, constants.DIALECT_POSTGRESQL},
		{"TIMESTAMP WITH TIME ZONE - Alt (ddl.String)", "TIMESTAMP WITH TIME ZONE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP WITH TIME ZONE - Alt (ddl.Int64)", "TIMESTAMP WITH TIME ZONE", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP WITH LOCAL TIME ZONE - Default", "TIMESTAMP WITH LOCAL TIME ZONE", "", false, ddl.Type{Name: ddl.Timestamp}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP WITH LOCAL TIME ZONE - PG PK", "TIMESTAMP WITH LOCAL TIME ZONE", "", true, ddl.Type{Name: ddl.Timestamp}, constants.DIALECT_POSTGRESQL},
		{"TIMESTAMP WITH LOCAL TIME ZONE - Alt (ddl.String)", "TIMESTAMP WITH LOCAL TIME ZONE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"TIMESTAMP WITH LOCAL TIME ZONE - Alt (ddl.Int64)", "TIMESTAMP WITH LOCAL TIME ZONE", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"INTERVAL YEAR TO MONTH - Default", "INTERVAL YEAR TO MONTH", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"INTERVAL YEAR TO MONTH - PG PK", "INTERVAL YEAR TO MONTH", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"INTERVAL YEAR TO MONTH - Alt (ddl.Int64)", "INTERVAL YEAR TO MONTH", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"INTERVAL YEAR TO MONTH - Alt (ddl.Float64)", "INTERVAL YEAR TO MONTH", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"INTERVAL DAY TO SECOND - Default", "INTERVAL DAY TO SECOND", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"INTERVAL DAY TO SECOND - PG PK", "INTERVAL DAY TO SECOND", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"INTERVAL DAY TO SECOND - Alt (ddl.Int64)", "INTERVAL DAY TO SECOND", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"INTERVAL DAY TO SECOND - Alt (ddl.Float64)", "INTERVAL DAY TO SECOND", ddl.Float64, false, ddl.Type{Name: ddl.Float64}, constants.DIALECT_GOOGLESQL},
		{"RAW - Default", "RAW", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"RAW - PG PK", "RAW", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"RAW - Alt (ddl.String)", "RAW", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"LONG RAW - Default", "LONG RAW", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"LONG RAW - PG PK", "LONG RAW", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"LONG RAW - Alt (ddl.String)", "LONG RAW", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"BLOB - Default", "BLOB", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"BLOB - PG PK", "BLOB", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"BLOB - Alt (ddl.String)", "BLOB", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"CLOB - Default", "CLOB", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"CLOB - PG PK", "CLOB", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"CLOB - Alt (ddl.Bytes)", "CLOB", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NCLOB - Default", "NCLOB", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NCLOB - PG PK", "NCLOB", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"NCLOB - Alt (ddl.Bytes)", "NCLOB", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"BFILE - Default", "BFILE", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"BFILE - PG PK", "BFILE", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"BFILE - Alt (ddl.Bytes)", "BFILE", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"LONG - Default", "LONG", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"LONG - PG PK", "LONG", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"LONG - Alt (ddl.Bytes)", "LONG", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ROWID - Default", "ROWID", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ROWID - PG PK", "ROWID", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"ROWID - Alt (ddl.Bytes)", "ROWID", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ROWID - Alt (ddl.Int64)", "ROWID", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"UROWID - Default", "UROWID", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"UROWID - PG PK", "UROWID", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"UROWID - Alt (ddl.Bytes)", "UROWID", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"UROWID - Alt (ddl.Int64)", "UROWID", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"BOOLEAN - Default", "BOOLEAN", "", false, ddl.Type{Name: ddl.Bool}, constants.DIALECT_GOOGLESQL},
		{"BOOLEAN - PG PK", "BOOLEAN", "", true, ddl.Type{Name: ddl.Bool}, constants.DIALECT_POSTGRESQL},
		{"BOOLEAN - Alt (ddl.Int64)", "BOOLEAN", ddl.Int64, false, ddl.Type{Name: ddl.Int64}, constants.DIALECT_GOOGLESQL},
		{"BOOLEAN - Alt (ddl.String)", "BOOLEAN", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"JSON - Default", "JSON", "", false, ddl.Type{Name: ddl.JSON}, constants.DIALECT_GOOGLESQL},
		{"JSON - PG PK", "JSON", "", true, ddl.Type{Name: ddl.JSON}, constants.DIALECT_POSTGRESQL},
		{"JSON - Alt (ddl.String)", "JSON", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"JSON - Alt (ddl.Bytes)", "JSON", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"XMLType - Default", "XMLType", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"XMLType - PG PK", "XMLType", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"XMLType - Alt (ddl.Bytes)", "XMLType", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SDO_GEOMETRY - Default", "SDO_GEOMETRY", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SDO_GEOMETRY - PG PK", "SDO_GEOMETRY", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SDO_GEOMETRY - Alt (ddl.Bytes)", "SDO_GEOMETRY", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SDO_GEOMETRY - Alt (ddl.JSON)", "SDO_GEOMETRY", ddl.JSON, false, ddl.Type{Name: ddl.JSON}, constants.DIALECT_GOOGLESQL},
		{"SDO_TOPO_GEOMETRY - Default", "SDO_TOPO_GEOMETRY", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SDO_TOPO_GEOMETRY - PG PK", "SDO_TOPO_GEOMETRY", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SDO_TOPO_GEOMETRY - Alt (ddl.Bytes)", "SDO_TOPO_GEOMETRY", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SDO_TOPO_GEOMETRY - Alt (ddl.JSON)", "SDO_TOPO_GEOMETRY", ddl.JSON, false, ddl.Type{Name: ddl.JSON}, constants.DIALECT_GOOGLESQL},
		{"SDO_GEORASTER - Default", "SDO_GEORASTER", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SDO_GEORASTER - PG PK", "SDO_GEORASTER", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SDO_GEORASTER - Alt (ddl.String)", "SDO_GEORASTER", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"VECTOR - Default", "VECTOR", "", false, ddl.Type{Name: ddl.Float32, IsArray: true}, constants.DIALECT_GOOGLESQL},
		{"VECTOR - PG PK", "VECTOR", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"VECTOR - Alt (ddl.Float64)", "VECTOR", ddl.Float64, false, ddl.Type{Name: ddl.Float64, IsArray: true}, constants.DIALECT_GOOGLESQL},
		{"VECTOR - Alt (ddl.Bytes)", "VECTOR", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength, IsArray: true}, constants.DIALECT_GOOGLESQL},
		{"ANYDATA - Default", "ANYDATA", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ANYDATA - PG PK", "ANYDATA", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"ANYDATA - Alt (ddl.String)", "ANYDATA", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ANYTYPE - Default", "ANYTYPE", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ANYTYPE - PG PK", "ANYTYPE", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"ANYTYPE - Alt (ddl.String)", "ANYTYPE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ANYDATASET - Default", "ANYDATASET", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ANYDATASET - PG PK", "ANYDATASET", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"ANYDATASET - Alt (ddl.String)", "ANYDATASET", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"URIType - Default", "URIType", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"URIType - PG PK", "URIType", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"URIType - Alt (ddl.Bytes)", "URIType", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"DBUriType - Default", "DBUriType", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"DBUriType - PG PK", "DBUriType", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"DBUriType - Alt (ddl.Bytes)", "DBUriType", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"XDBUriType - Default", "XDBUriType", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"XDBUriType - PG PK", "XDBUriType", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"XDBUriType - Alt (ddl.Bytes)", "XDBUriType", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"HttpUriType - Default", "HttpUriType", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"HttpUriType - PG PK", "HttpUriType", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"HttpUriType - Alt (ddl.Bytes)", "HttpUriType", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"Expression - Default", "Expression", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"Expression - PG PK", "Expression", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"Expression - Alt (ddl.Bytes)", "Expression", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ORDAUDIO - Default", "ORDAUDIO", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ORDAUDIO - PG PK", "ORDAUDIO", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"ORDAUDIO - Alt (ddl.String)", "ORDAUDIO", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ORDIMAGE - Default", "ORDIMAGE", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ORDIMAGE - PG PK", "ORDIMAGE", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"ORDIMAGE - Alt (ddl.String)", "ORDIMAGE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ORDVIDEO - Default", "ORDVIDEO", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ORDVIDEO - PG PK", "ORDVIDEO", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"ORDVIDEO - Alt (ddl.String)", "ORDVIDEO", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ORDDOC - Default", "ORDDOC", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ORDDOC - PG PK", "ORDDOC", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"ORDDOC - Alt (ddl.String)", "ORDDOC", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_STILLIMAGE - Default", "SI_STILLIMAGE", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_STILLIMAGE - PG PK", "SI_STILLIMAGE", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SI_STILLIMAGE - Alt (ddl.String)", "SI_STILLIMAGE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_COLOR - Default", "SI_COLOR", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_COLOR - PG PK", "SI_COLOR", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SI_COLOR - Alt (ddl.String)", "SI_COLOR", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_AVERAGECOLOR - Default", "SI_AVERAGECOLOR", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_AVERAGECOLOR - PG PK", "SI_AVERAGECOLOR", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SI_AVERAGECOLOR - Alt (ddl.String)", "SI_AVERAGECOLOR", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_COLORHISTOGRAM - Default", "SI_COLORHISTOGRAM", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_COLORHISTOGRAM - PG PK", "SI_COLORHISTOGRAM", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SI_COLORHISTOGRAM - Alt (ddl.String)", "SI_COLORHISTOGRAM", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_POSITIONALCOLOR - Default", "SI_POSITIONALCOLOR", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_POSITIONALCOLOR - PG PK", "SI_POSITIONALCOLOR", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SI_POSITIONALCOLOR - Alt (ddl.String)", "SI_POSITIONALCOLOR", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_TEXTURE - Default", "SI_TEXTURE", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_TEXTURE - PG PK", "SI_TEXTURE", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SI_TEXTURE - Alt (ddl.String)", "SI_TEXTURE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_FEATURELIST - Default", "SI_FEATURELIST", "", false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"SI_FEATURELIST - PG PK", "SI_FEATURELIST", "", true, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"SI_FEATURELIST - Alt (ddl.String)", "SI_FEATURELIST", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"MLSLABEL - Default", "MLSLABEL", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"MLSLABEL - PG PK", "MLSLABEL", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"MLSLABEL - Alt (ddl.Bytes)", "MLSLABEL", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"REF - Default", "REF", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"REF - PG PK", "REF", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"REF - Alt (ddl.Bytes)", "REF", ddl.Bytes, false, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"VARRAY - Default", "VARRAY", "", false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength, IsArray: true}, constants.DIALECT_GOOGLESQL},
		{"VARRAY - PG PK", "VARRAY", "", true, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_POSTGRESQL},
		{"VARRAY - Alt (ddl.JSON)", "VARRAY", ddl.JSON, false, ddl.Type{Name: ddl.JSON, IsArray: true}, constants.DIALECT_GOOGLESQL},
		{"NESTED TABLE - Default", "NESTED TABLE", "", false, ddl.Type{Name: ddl.JSON}, constants.DIALECT_GOOGLESQL},
		{"NESTED TABLE - PG PK", "NESTED TABLE", "", true, ddl.Type{Name: ddl.JSON}, constants.DIALECT_POSTGRESQL},
		{"NESTED TABLE - Alt (ddl.String)", "NESTED TABLE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"ASSOCIATIVE ARRAY - Default", "ASSOCIATIVE ARRAY", "", false, ddl.Type{Name: ddl.JSON}, constants.DIALECT_GOOGLESQL},
		{"ASSOCIATIVE ARRAY - PG PK", "ASSOCIATIVE ARRAY", "", true, ddl.Type{Name: ddl.JSON}, constants.DIALECT_POSTGRESQL},
		{"ASSOCIATIVE ARRAY - Alt (ddl.String)", "ASSOCIATIVE ARRAY", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"OBJECT TYPE - Default", "OBJECT TYPE", "", false, ddl.Type{Name: ddl.JSON}, constants.DIALECT_GOOGLESQL},
		{"OBJECT TYPE - PG PK", "OBJECT TYPE", "", true, ddl.Type{Name: ddl.JSON}, constants.DIALECT_POSTGRESQL},
		{"OBJECT TYPE - Alt (ddl.String)", "OBJECT TYPE", ddl.String, false, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv.SpDialect = tc.dialect
			srcSchemaType := schema.Type{Name: tc.srcType}
			actual, _ := td.ToSpannerType(conv, tc.spType, srcSchemaType, tc.isPk)
			assert.Equal(t, tc.expected, actual)
		})
	}
}

func TestToSpannerTypeCharLength(t *testing.T) {
	conv := internal.MakeConv()
	td := ToDdlImpl{}
	tests := []struct {
		name     string
		srcType  schema.Type
		spType   string
		expected ddl.Type
		dialect  string
	}{
		{"VARCHAR2(100)", schema.Type{Name: "VARCHAR2", Mods: []int64{100}}, "", ddl.Type{Name: ddl.String, Len: 100}, constants.DIALECT_GOOGLESQL},
		{"CHAR(10)", schema.Type{Name: "CHAR", Mods: []int64{10}}, "", ddl.Type{Name: ddl.String, Len: 10}, constants.DIALECT_GOOGLESQL},
		{"NVARCHAR2(50)", schema.Type{Name: "NVARCHAR2", Mods: []int64{50}}, "", ddl.Type{Name: ddl.String, Len: 50}, constants.DIALECT_GOOGLESQL},
		{"NCHAR(5)", schema.Type{Name: "NCHAR", Mods: []int64{5}}, "", ddl.Type{Name: ddl.String, Len: 5}, constants.DIALECT_GOOGLESQL},
		{"VARCHAR2(100) explicit String", schema.Type{Name: "VARCHAR2", Mods: []int64{100}}, ddl.String, ddl.Type{Name: ddl.String, Len: 100}, constants.DIALECT_GOOGLESQL},
		{"VARCHAR2(100) PG", schema.Type{Name: "VARCHAR2", Mods: []int64{100}}, "", ddl.Type{Name: ddl.String, Len: 100}, constants.DIALECT_POSTGRESQL},
		{"CHAR(10) PG", schema.Type{Name: "CHAR", Mods: []int64{10}}, "", ddl.Type{Name: ddl.String, Len: 10}, constants.DIALECT_POSTGRESQL},
		{"VARCHAR2(100) to Bytes", schema.Type{Name: "VARCHAR2", Mods: []int64{100}}, ddl.Bytes, ddl.Type{Name: ddl.Bytes, Len: 100}, constants.DIALECT_GOOGLESQL},
		{"NCHAR(5) to Bytes", schema.Type{Name: "NCHAR", Mods: []int64{5}}, ddl.Bytes, ddl.Type{Name: ddl.Bytes, Len: 5}, constants.DIALECT_GOOGLESQL},
		{"VARCHAR2(100) to Bytes PG", schema.Type{Name: "VARCHAR2", Mods: []int64{100}}, ddl.Bytes, ddl.Type{Name: ddl.Bytes, Len: 100}, constants.DIALECT_POSTGRESQL},
		{"VARCHAR2 without length to Bytes stays MAX", schema.Type{Name: "VARCHAR2"}, ddl.Bytes, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"VARCHAR2 without length", schema.Type{Name: "VARCHAR2"}, "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"VARCHAR2 zero length", schema.Type{Name: "VARCHAR2", Mods: []int64{0}}, "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"NUMBER(10) to String stays MAX", schema.Type{Name: "NUMBER", Mods: []int64{10}}, ddl.String, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
		{"CLOB unaffected", schema.Type{Name: "CLOB"}, "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, constants.DIALECT_GOOGLESQL},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv.SpDialect = tc.dialect
			actual, _ := td.ToSpannerType(conv, tc.spType, tc.srcType, false)
			assert.Equal(t, tc.expected, actual)
		})
	}
}

func TestToSpannerTypeRawLength(t *testing.T) {
	conv := internal.MakeConv()
	td := ToDdlImpl{}
	raw := func(mods ...int64) schema.Type { return schema.Type{Name: "RAW", Mods: mods} }
	tests := []struct {
		name           string
		srcType        schema.Type
		spType         string
		isPk           bool
		dialect        string
		expected       ddl.Type
		expectedIssues []internal.SchemaIssue
	}{
		{"RAW(16)", raw(16), "", false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: 16}, nil},
		{"RAW(16) PK", raw(16), "", true, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: 16}, nil},
		{"RAW(1)", raw(1), "", false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: 1}, nil},
		{"RAW(2000)", raw(2000), "", false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: 2000}, nil},
		{"RAW(32767) extended", raw(32767), "", false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: 32767}, nil},
		{"RAW(16) PG PK", raw(16), "", true, constants.DIALECT_POSTGRESQL, ddl.Type{Name: ddl.Bytes, Len: 16}, []internal.SchemaIssue{internal.PGBytesLengthNotSupported}},
		{"RAW(16) PG", raw(16), "", false, constants.DIALECT_POSTGRESQL, ddl.Type{Name: ddl.Bytes, Len: 16}, []internal.SchemaIssue{internal.PGBytesLengthNotSupported}},
		{"RAW without length PG", raw(), "", false, constants.DIALECT_POSTGRESQL, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, nil},
		{"RAW(16) explicit Bytes", raw(16), ddl.Bytes, false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: 16}, nil},
		{"RAW(16) to String stays MAX", raw(16), ddl.String, false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.Widened}},
		{"RAW without length", raw(), "", false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, nil},
		{"RAW zero length", raw(0), "", false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, nil},
		// BLOB and LONG RAW have no declared length, so they stay BYTES(MAX) (with a
		// possible overflow warning since their values can exceed 10 MiB).
		{"BLOB unaffected", schema.Type{Name: "BLOB"}, "", false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.PossibleOverflow}},
		{"LONG RAW unaffected", schema.Type{Name: "LONG RAW"}, "", false, constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.PossibleOverflow}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv.SpDialect = tc.dialect
			actual, issues := td.ToSpannerType(conv, tc.spType, tc.srcType, tc.isPk)
			assert.Equal(t, tc.expected, actual)
			assert.Equal(t, tc.expectedIssues, issues)
		})
	}
}

func TestToSpannerTypeNumeric(t *testing.T) {
	conv := internal.MakeConv()
	td := ToDdlImpl{}
	gsql, pg := constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL
	num := func(mods ...int64) schema.Type { return schema.Type{Name: "NUMBER", Mods: mods} }
	numericIssue := []internal.SchemaIssue{internal.Numeric}
	overflowIssue := []internal.SchemaIssue{internal.PossibleOverflow}
	tests := []struct {
		name           string
		srcType        schema.Type
		spType         string
		isPk           bool
		dialect        string
		expected       ddl.Type
		expectedIssues []internal.SchemaIssue
	}{
		// Integers that always fit INT64.
		{"NUMBER(1)", num(1), "", false, gsql, ddl.Type{Name: ddl.Int64}, nil},
		{"NUMBER(9)", num(9), "", false, gsql, ddl.Type{Name: ddl.Int64}, nil},
		{"NUMBER(18)", num(18), "", false, gsql, ddl.Type{Name: ddl.Int64}, nil},
		{"NUMBER(5,-2)", num(5, -2), "", false, gsql, ddl.Type{Name: ddl.Int64}, nil},
		{"NUMBER(10) PK", num(10), "", true, gsql, ddl.Type{Name: ddl.Int64}, nil},
		{"NUMBER(10) PG PK", num(10), "", true, pg, ddl.Type{Name: ddl.Int64}, nil},
		{"NUMBER(17,-2) needs 19 digits", num(17, -2), "", false, gsql, ddl.Type{Name: ddl.Numeric}, nil},
		// Values that fit NUMERIC.
		{"NUMBER(19)", num(19), "", false, gsql, ddl.Type{Name: ddl.Numeric}, nil},
		{"NUMBER(29)", num(29), "", false, gsql, ddl.Type{Name: ddl.Numeric}, nil},
		{"NUMBER(10,2)", num(10, 2), "", false, gsql, ddl.Type{Name: ddl.Numeric}, nil},
		{"NUMBER(38,9)", num(38, 9), "", false, gsql, ddl.Type{Name: ddl.Numeric}, nil},
		{"NUMBER(3,5)", num(3, 5), "", false, gsql, ddl.Type{Name: ddl.Numeric}, nil},
		{"NUMBER(10,2) PG", num(10, 2), "", false, pg, ddl.Type{Name: ddl.Numeric}, nil},
		// Values that exceed GoogleSQL NUMERIC.
		{"NUMBER(30)", num(30), "", false, gsql, ddl.Type{Name: ddl.Numeric}, numericIssue},
		{"NUMBER(38)", num(38), "", false, gsql, ddl.Type{Name: ddl.Numeric}, numericIssue},
		{"NUMBER(38,2)", num(38, 2), "", false, gsql, ddl.Type{Name: ddl.Numeric}, numericIssue},
		{"NUMBER(38,10)", num(38, 10), "", false, gsql, ddl.Type{Name: ddl.Numeric}, numericIssue},
		{"NUMBER", num(), "", false, gsql, ddl.Type{Name: ddl.Numeric}, numericIssue},
		{"NUMBER(38) PG", num(38), "", false, pg, ddl.Type{Name: ddl.Numeric}, nil},
		{"NUMBER PG", num(), "", false, pg, ddl.Type{Name: ddl.Numeric}, nil},
		{"NUMBER(38) PG PK", num(38), "", true, pg, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.NumericPKNotSupported}},
		// Explicit target types.
		{"NUMBER(9) -> INT64", num(9), ddl.Int64, false, gsql, ddl.Type{Name: ddl.Int64}, nil},
		{"NUMBER(38) -> INT64", num(38), ddl.Int64, false, gsql, ddl.Type{Name: ddl.Int64}, overflowIssue},
		{"NUMBER(9) -> NUMERIC", num(9), ddl.Numeric, false, gsql, ddl.Type{Name: ddl.Numeric}, nil},
		{"NUMBER(38) -> NUMERIC", num(38), ddl.Numeric, false, gsql, ddl.Type{Name: ddl.Numeric}, numericIssue},
		{"NUMBER(9) -> STRING", num(9), ddl.String, false, gsql, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.Widened}},
		{"NUMBER(9) -> FLOAT64", num(9), ddl.Float64, false, gsql, ddl.Type{Name: ddl.Float64}, []internal.SchemaIssue{internal.Widened}},
		// INTEGER (NUMBER(*,0)).
		{"INTEGER", schema.Type{Name: "INTEGER"}, "", false, gsql, ddl.Type{Name: ddl.Int64}, overflowIssue},
		{"INTEGER PG PK", schema.Type{Name: "INTEGER"}, "", true, pg, ddl.Type{Name: ddl.Int64}, overflowIssue},
		{"INTEGER -> NUMERIC", schema.Type{Name: "INTEGER"}, ddl.Numeric, false, gsql, ddl.Type{Name: ddl.Numeric}, numericIssue},
		{"INTEGER -> NUMERIC PG", schema.Type{Name: "INTEGER"}, ddl.Numeric, false, pg, ddl.Type{Name: ddl.Numeric}, nil},
		// FLOAT(p): p is binary precision.
		{"FLOAT(10)", schema.Type{Name: "FLOAT", Mods: []int64{10}}, "", false, gsql, ddl.Type{Name: ddl.Float64}, nil},
		{"FLOAT(53)", schema.Type{Name: "FLOAT", Mods: []int64{53}}, "", false, gsql, ddl.Type{Name: ddl.Float64}, nil},
		{"FLOAT(63) / REAL", schema.Type{Name: "FLOAT", Mods: []int64{63}}, "", false, gsql, ddl.Type{Name: ddl.Float64}, numericIssue},
		{"FLOAT(126) / DOUBLE PRECISION", schema.Type{Name: "FLOAT", Mods: []int64{126}}, "", false, gsql, ddl.Type{Name: ddl.Float64}, numericIssue},
		{"FLOAT(126) PG", schema.Type{Name: "FLOAT", Mods: []int64{126}}, "", false, pg, ddl.Type{Name: ddl.Float64}, numericIssue},
		{"FLOAT(126) PK", schema.Type{Name: "FLOAT", Mods: []int64{126}}, "", true, gsql, ddl.Type{Name: ddl.Numeric}, nil},
		{"FLOAT(126) -> NUMERIC", schema.Type{Name: "FLOAT", Mods: []int64{126}}, ddl.Numeric, false, gsql, ddl.Type{Name: ddl.Numeric}, numericIssue},
		// Unchanged binary floating point types.
		{"BINARY_FLOAT", schema.Type{Name: "BINARY_FLOAT"}, "", false, gsql, ddl.Type{Name: ddl.Float32}, nil},
		{"BINARY_DOUBLE", schema.Type{Name: "BINARY_DOUBLE"}, "", false, gsql, ddl.Type{Name: ddl.Float64}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv.SpDialect = tc.dialect
			actual, issues := td.ToSpannerType(conv, tc.spType, tc.srcType, tc.isPk)
			assert.Equal(t, tc.expected, actual)
			assert.Equal(t, tc.expectedIssues, issues)
		})
	}
}

func TestToSpannerTypeWarnings(t *testing.T) {
	conv := internal.MakeConv()
	td := ToDdlImpl{}
	typ := func(name string, mods ...int64) schema.Type { return schema.Type{Name: name, Mods: mods} }
	noTz := []internal.SchemaIssue{internal.Datetime}
	overflow := []internal.SchemaIssue{internal.PossibleOverflow}
	widened := []internal.SchemaIssue{internal.Widened}
	tests := []struct {
		name           string
		srcType        schema.Type
		spType         string
		expected       ddl.Type
		expectedIssues []internal.SchemaIssue
	}{
		// #1444: date/time types without a time zone mapped to TIMESTAMP.
		{"DATE", typ("DATE"), "", ddl.Type{Name: ddl.Timestamp}, noTz},
		{"TIMESTAMP(6)", typ("TIMESTAMP(6)"), "", ddl.Type{Name: ddl.Timestamp}, noTz},
		{"TIMESTAMP(0)", typ("TIMESTAMP(0)"), "", ddl.Type{Name: ddl.Timestamp}, noTz},
		// #1489: TIMESTAMP WITH TIME ZONE stores an offset or region with each
		// value, which Spanner TIMESTAMP does not keep. WITH LOCAL TIME ZONE
		// normalizes values to the database time zone and stores no offset.
		{"TIMESTAMP(6) WITH TIME ZONE", typ("TIMESTAMP(6) WITH TIME ZONE"), "", ddl.Type{Name: ddl.Timestamp}, []internal.SchemaIssue{internal.TimestampOffsetDropped}},
		{"TIMESTAMP WITH TIME ZONE", typ("TIMESTAMP WITH TIME ZONE"), "", ddl.Type{Name: ddl.Timestamp}, []internal.SchemaIssue{internal.TimestampOffsetDropped}},
		{"TIMESTAMP(6) WITH TIME ZONE -> STRING", typ("TIMESTAMP(6) WITH TIME ZONE"), ddl.String, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, widened},
		{"TIMESTAMP(6) WITH LOCAL TIME ZONE", typ("TIMESTAMP(6) WITH LOCAL TIME ZONE"), "", ddl.Type{Name: ddl.Timestamp}, nil},
		{"DATE -> DATE", typ("DATE"), ddl.Date, ddl.Type{Name: ddl.Date}, widened},
		{"TIMESTAMP(6) -> STRING", typ("TIMESTAMP(6)"), ddl.String, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, widened},
		// #1445: intervals stored as strings.
		{"INTERVAL DAY TO SECOND", typ("INTERVAL DAY(3) TO SECOND(2)"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, widened},
		{"INTERVAL YEAR TO MONTH", typ("INTERVAL YEAR(4) TO MONTH"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, widened},
		// #1443: large objects that can exceed the Spanner per value limit.
		{"LONG RAW", typ("LONG RAW"), "", ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, overflow},
		{"BLOB", typ("BLOB"), "", ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, overflow},
		{"BLOB -> STRING", typ("BLOB"), ddl.String, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.Widened, internal.PossibleOverflow}},
		{"CLOB", typ("CLOB"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, overflow},
		{"NCLOB", typ("NCLOB"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, overflow},
		{"LONG", typ("LONG"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, overflow},
		{"CLOB -> BYTES", typ("CLOB"), ddl.Bytes, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.Widened, internal.PossibleOverflow}},
		// Types split out of the LOB branches keep their previous behaviour.
		// XMLTYPE values can exceed the Spanner per value limit.
		{"XMLTYPE", typ("XMLTYPE"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, overflow},
		{"XMLTYPE -> BYTES", typ("XMLTYPE"), ddl.Bytes, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.Widened, internal.PossibleOverflow}},
		// BFILE content (a file outside of the database) cannot be migrated.
		{"BFILE", typ("BFILE"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.NoGoodType}},
		{"BFILE -> BYTES", typ("BFILE"), ddl.Bytes, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.NoGoodType}},
		// Types split out of the LOB/XMLTYPE branches keep their previous behaviour.
		{"URITYPE unchanged", typ("URITYPE"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, nil},
		{"ANYDATA unchanged", typ("ANYDATA"), "", ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, nil},
		// #1514: UROWID(n) emits Widened warning; ROWID remains STRING(MAX) without warning.
		{"UROWID(100)", typ("UROWID", 100), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, widened},
		{"UROWID(4000)", typ("UROWID", 4000), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, widened},
		{"UROWID(100) -> STRING", typ("UROWID", 100), ddl.String, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, widened},
		{"ROWID unchanged", typ("ROWID"), "", ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, nil},
		{"ROWID -> STRING", typ("ROWID"), ddl.String, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, nil},
	}
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		for _, tc := range tests {
			t.Run(dialect+"/"+tc.name, func(t *testing.T) {
				conv.SpDialect = dialect
				actual, issues := td.ToSpannerType(conv, tc.spType, tc.srcType, false)
				assert.Equal(t, tc.expected, actual)
				assert.Equal(t, tc.expectedIssues, issues)
			})
		}
	}
}

func TestGetColumnAutoGen(t *testing.T) {
	conv := internal.MakeConv()
	td := ToDdlImpl{}

	// Oracle IDENTITY columns are read as AUTO_INCREMENT and map to Spanner IDENTITY.
	autoGen, err := td.GetColumnAutoGen(conv, ddl.AutoGenCol{Name: constants.AUTO_INCREMENT, GenerationType: constants.AUTO_INCREMENT}, "c1", "t1")
	assert.Nil(t, err)
	assert.Equal(t, &ddl.AutoGenCol{Name: constants.IDENTITY, GenerationType: constants.IDENTITY, IdentityOptions: conv.DefaultIdentityOptions}, autoGen)

	// Oracle sequence-backed defaults attach to the corresponding Spanner sequence.
	conv.SpSequences["s1"] = ddl.Sequence{Id: "s1", Name: "ORD_SEQ", SequenceKind: "BIT REVERSED POSITIVE"}
	autoGen, err = td.GetColumnAutoGen(conv, ddl.AutoGenCol{Name: "ORD_SEQ", GenerationType: constants.SEQUENCE}, "c1", "t1")
	assert.Nil(t, err)
	assert.Equal(t, &ddl.AutoGenCol{Name: "ORD_SEQ", GenerationType: constants.SEQUENCE}, autoGen)
	assert.Equal(t, []string{"c1"}, conv.SpSequences["s1"].ColumnsUsingSeq["t1"])

	// Missing sequence returns an error rather than emitting dangling DDL.
	autoGen, err = td.GetColumnAutoGen(conv, ddl.AutoGenCol{Name: "MISSING_SEQ", GenerationType: constants.SEQUENCE}, "c2", "t1")
	assert.NotNil(t, err)
	assert.Equal(t, &ddl.AutoGenCol{}, autoGen)

	// Anything else is not supported, but never returns nil.
	autoGen, err = td.GetColumnAutoGen(conv, ddl.AutoGenCol{Name: "x", GenerationType: "x"}, "c1", "t1")
	assert.NotNil(t, err)
	assert.Equal(t, &ddl.AutoGenCol{}, autoGen)
}

// An Oracle NUMBER column can optionally be mapped to INT64, with a PossibleOverflow
// warning when its precision is unspecified or exceeds INT64.
func TestToSpannerTypeNumberAsInt64(t *testing.T) {
	conv := internal.MakeConv()
	td := ToDdlImpl{}
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		conv.SpDialect = dialect
		ty, issues := td.ToSpannerType(conv, ddl.Int64, schema.Type{Name: "NUMBER"}, true)
		assert.Equal(t, ddl.Type{Name: ddl.Int64}, ty, dialect)
		assert.Equal(t, []internal.SchemaIssue{internal.PossibleOverflow}, issues, dialect)
		ty, issues = td.ToSpannerType(conv, ddl.Int64, schema.Type{Name: "NUMBER", Mods: []int64{10}}, true)
		assert.Equal(t, ddl.Type{Name: ddl.Int64}, ty, dialect)
		assert.Nil(t, issues, dialect)
	}
}
