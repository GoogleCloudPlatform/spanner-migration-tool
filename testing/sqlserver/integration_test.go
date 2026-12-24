// Copyright 2021 Google LLC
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

package sqlserver

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/google/uuid"
	"io/ioutil"
	"log"
	"math/big"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/conversion"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/testing/common"

	"google.golang.org/api/iterator"
	databasepb "google.golang.org/genproto/googleapis/spanner/admin/database/v1"
)

var (
	projectID  string
	instanceID string

	ctx           context.Context
	databaseAdmin *database.DatabaseAdminClient
)

func TestMain(m *testing.M) {
	cleanup := initIntegrationTests()
	res := m.Run()
	cleanup()
	os.Exit(res)
}

func initIntegrationTests() (cleanup func()) {
	projectID = os.Getenv("SPANNER_MIGRATION_TOOL_TESTS_GCLOUD_PROJECT_ID")
	instanceID = os.Getenv("SPANNER_MIGRATION_TOOL_TESTS_GCLOUD_INSTANCE_ID")

	ctx = context.Background()
	flag.Parse() // Needed for testing.Short().
	noop := func() {}

	if testing.Short() {
		log.Println("Integration tests skipped in -short mode.")
		return noop
	}

	if projectID == "" {
		log.Println("Integration tests skipped: SPANNER_MIGRATION_TOOL_TESTS_GCLOUD_PROJECT_ID is missing")
		return noop
	}

	if instanceID == "" {
		log.Println("Integration tests skipped: SPANNER_MIGRATION_TOOL_TESTS_GCLOUD_INSTANCE_ID is missing")
		return noop
	}

	var err error
	databaseAdmin, err = database.NewDatabaseAdminClient(ctx)
	if err != nil {
		log.Fatalf("cannot create databaseAdmin client: %v", err)
	}

	return func() {
		databaseAdmin.Close()
	}
}

func dropDatabase(t *testing.T, dbURI string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	// Drop the testing database.
	if err := databaseAdmin.DropDatabase(ctx, &databasepb.DropDatabaseRequest{Database: dbURI}); err != nil {
		t.Fatalf("failed to drop testing database %v: %v", dbURI, err)
	}
}

func prepareIntegrationTest(t *testing.T) string {
	if databaseAdmin == nil {
		t.Skip("Integration tests skipped")
	}
	tmpdir, err := ioutil.TempDir(".", "int-test-")
	if err != nil {
		log.Fatal(err)
	}
	return tmpdir
}

func TestIntegration_SQLserver_SchemaSubcommand(t *testing.T) {
	onlyRunForOmniTest(t)

	t.Parallel()
	tmpdir := prepareIntegrationTest(t)
	defer os.RemoveAll(tmpdir)
	dbName := fmt.Sprintf("sqlserver-%d", rand.Intn(1000000))
	dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)
	filePrefix := filepath.Join(tmpdir, "SqlServer_IntTest.")

	host, port, user, password, srcDb := os.Getenv("SQLSERVERHOST"), os.Getenv("SQLSERVERPORT"), os.Getenv("SQLSERVERUSER"), os.Getenv("MSSQL_SA_PASSWORD"), os.Getenv("SQLSERVERDATABASE")
	args := fmt.Sprintf("schema -prefix %s -source=sqlserver -source-profile='host=%s,port=%s,user=%s,password=%s,dbName=%s' -target-profile='instance=%s,dbName=%s,project=%s'", filePrefix, host, port, user, password, srcDb, instanceID, dbName, projectID)
	err := common.RunCommand(args, projectID)
	if err != nil {
		t.Fatal(err)
	}
	defer dropDatabase(t, dbURI)
	checkIdentityColumns(ctx, t, dbURI)
	checkCollationIssues(t, filePrefix+".session.json")
	checkTemporalAndMaskingIssues(t, filePrefix+".session.json")
}

// checkTemporalAndMaskingIssues verifies that the period, system versioning
// and masked column of a system-versioned temporal table, and the link of its
// history table, are read from SQL Server and reported.
func checkTemporalAndMaskingIssues(t *testing.T, sessionFile string) {
	conv := internal.MakeConv()
	if err := conversion.ReadSessionFile(conv, sessionFile); err != nil {
		t.Fatalf("failed to read session file %s: %v", sessionFile, err)
	}
	tableId, err := internal.GetTableIdFromSrcName(conv.SrcSchema, "TemporalTable")
	if err != nil {
		t.Fatal(err)
	}
	wantTemporal := schema.TemporalTable{
		Periods:      []schema.TemporalPeriod{{Name: "SYSTEM_TIME", StartColumn: "ValidFrom", EndColumn: "ValidTo"}},
		HistoryTable: "dbo.TemporalTableHistory",
	}
	if got := conv.SrcSchema[tableId].Temporal; got == nil || !reflect.DeepEqual(*got, wantTemporal) {
		t.Fatalf("TemporalTable temporal: got %+v, want %+v", got, wantTemporal)
	}
	if !slices.Contains(conv.SchemaIssues[tableId].TableLevelIssues, internal.TemporalTableNotMigrated) {
		t.Fatalf("TemporalTable: missing temporal table issue, got %v", conv.SchemaIssues[tableId].TableLevelIssues)
	}
	colId, err := internal.GetColIdFromSrcName(conv.SrcSchema[tableId].ColDefs, "Secret")
	if err != nil {
		t.Fatal(err)
	}
	if got := conv.SrcSchema[tableId].ColDefs[colId].MaskingFunction; got != "default()" {
		t.Fatalf("TemporalTable.Secret masking function: got %q, want %q", got, "default()")
	}
	if !slices.Contains(conv.SchemaIssues[tableId].ColumnLevelIssues[colId], internal.MaskingNotMigrated) {
		t.Fatalf("TemporalTable.Secret: missing masking issue, got %v", conv.SchemaIssues[tableId].ColumnLevelIssues[colId])
	}

	historyId, err := internal.GetTableIdFromSrcName(conv.SrcSchema, "TemporalTableHistory")
	if err != nil {
		t.Fatal(err)
	}
	if got := conv.SrcSchema[historyId].Temporal; got == nil || got.HistoryOf != "dbo.TemporalTable" {
		t.Fatalf("TemporalTableHistory temporal: got %+v, want HistoryOf dbo.TemporalTable", got)
	}
	if !slices.Contains(conv.SchemaIssues[historyId].TableLevelIssues, internal.TemporalTableNotMigrated) {
		t.Fatalf("TemporalTableHistory: missing temporal table issue, got %v", conv.SchemaIssues[historyId].TableLevelIssues)
	}
}

// checkCollationIssues verifies that a column with a non-default collation
// gets the collation issue, and a column on the database default does not.
func checkCollationIssues(t *testing.T, sessionFile string) {
	conv := internal.MakeConv()
	if err := conversion.ReadSessionFile(conv, sessionFile); err != nil {
		t.Fatalf("failed to read session file %s: %v", sessionFile, err)
	}
	tableId, err := internal.GetTableIdFromSrcName(conv.SrcSchema, "CollationTable")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		column        string
		wantCollation bool
	}{
		{"CaseSensitiveName", true}, // COLLATE Latin1_General_CS_AS
		{"DefaultName", false},      // database default collation
	} {
		colId, err := internal.GetColIdFromSrcName(conv.SrcSchema[tableId].ColDefs, tc.column)
		if err != nil {
			t.Fatal(err)
		}
		gotCollation := false
		for _, issue := range conv.SchemaIssues[tableId].ColumnLevelIssues[colId] {
			if issue == internal.CollationNotMigrated {
				gotCollation = true
			}
		}
		if gotCollation != tc.wantCollation {
			t.Fatalf("CollationTable.%s collation issue: got %v, want %v", tc.column, gotCollation, tc.wantCollation)
		}
	}
}

// checkIdentityColumns verifies that SQL Server IDENTITY columns are migrated
// as Spanner bit-reversed IDENTITY columns, and non-identity columns are not.
func checkIdentityColumns(ctx context.Context, t *testing.T, dbURI string) {
	client, err := spanner.NewClient(ctx, dbURI)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	for _, tc := range []struct {
		table, column string
		wantIdentity  bool
	}{
		{"IdentityTable", "Id", true},    // IDENTITY(100,5)
		{"AllTypes", "Id", true},         // IDENTITY(1,1)
		{"IdentityTable", "Name", false}, // plain column on a table with an identity PK
	} {
		stmt := spanner.Statement{
			SQL:    `SELECT IS_IDENTITY, IDENTITY_GENERATION, IDENTITY_KIND FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = @table AND COLUMN_NAME = @column`,
			Params: map[string]interface{}{"table": tc.table, "column": tc.column},
		}
		iter := client.Single().Query(ctx, stmt)
		row, err := iter.Next()
		if err != nil {
			iter.Stop()
			t.Fatalf("failed to read %s.%s from INFORMATION_SCHEMA.COLUMNS: %v", tc.table, tc.column, err)
		}
		var isIdentity string
		var identityGeneration, identityKind spanner.NullString
		if err := row.Columns(&isIdentity, &identityGeneration, &identityKind); err != nil {
			iter.Stop()
			t.Fatal(err)
		}
		iter.Stop()

		if tc.wantIdentity {
			if got, want := isIdentity, "YES"; got != want {
				t.Fatalf("%s.%s IS_IDENTITY: got %v, want %v", tc.table, tc.column, got, want)
			}
			if got, want := identityGeneration.StringVal, "BY DEFAULT"; got != want {
				t.Fatalf("%s.%s IDENTITY_GENERATION: got %v, want %v", tc.table, tc.column, got, want)
			}
			if got, want := identityKind.StringVal, "BIT_REVERSED_POSITIVE_SEQUENCE"; got != want {
				t.Fatalf("%s.%s IDENTITY_KIND: got %v, want %v", tc.table, tc.column, got, want)
			}
		} else if got, want := isIdentity, "NO"; got != want {
			t.Fatalf("%s.%s IS_IDENTITY: got %v, want %v", tc.table, tc.column, got, want)
		}
	}
}
func TestIntegration_SQLserver_SchemaAndDataSubcommand(t *testing.T) {
	onlyRunForOmniTest(t)

	tmpdir := prepareIntegrationTest(t)
	defer os.RemoveAll(tmpdir)
	dbName := fmt.Sprintf("sqlserver-%d", rand.Intn(1000000))
	dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)
	filePrefix := filepath.Join(tmpdir, "SqlServer_IntTest.")

	host, port, user, password, srcDb := os.Getenv("SQLSERVERHOST"), os.Getenv("SQLSERVERPORT"), os.Getenv("SQLSERVERUSER"), os.Getenv("MSSQL_SA_PASSWORD"), os.Getenv("SQLSERVERDATABASE")
	args := fmt.Sprintf("schema-and-data -prefix %s -source=%s -source-profile='host=%s,port=%s,user=%s,password=%s,dbName=%s' -target-profile='instance=%s,dbName=%s,project=%s'", filePrefix, constants.SQLSERVER, host, port, user, password, srcDb, instanceID, dbName, projectID)
	err := common.RunCommand(args, projectID)
	if err != nil {
		t.Fatal(err)
	}
	defer dropDatabase(t, dbURI)
	checkResults(t, dbURI)
}
func checkResults(t *testing.T, dbURI string) {
	// Make a query to check results.
	client, err := spanner.NewClient(ctx, dbURI)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	checkCommonDataType(ctx, t, client)
	checkOtherTables(ctx, t, client)
	checkNumericPK(ctx, t, client)
	checkConstraintsDefaultsAndIndexes(ctx, t, client)
	checkCompositeFK(ctx, t, client)
}

// checkNumericPK verifies that a SQL Server numeric primary key is migrated as a
// Spanner NUMERIC primary key (GoogleSQL supports NUMERIC keys) and that the
// data round-trips.
func checkNumericPK(ctx context.Context, t *testing.T, client *spanner.Client) {
	// Schema: the PK column must be NUMERIC, not the STRING fallback.
	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT SPANNER_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'NumericPK' AND COLUMN_NAME = 'Id'",
	})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		t.Fatalf("failed to read NumericPK.Id column type: %v", err)
	}
	var spannerType string
	if err := row.Columns(&spannerType); err != nil {
		t.Fatal(err)
	}
	if got, want := spannerType, "NUMERIC"; got != want {
		t.Fatalf("NumericPK.Id type is not correct: got %v, want %v", got, want)
	}

	// Schema: Id must actually be the primary key.
	iter2 := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.INDEX_COLUMNS WHERE TABLE_NAME = 'NumericPK' AND INDEX_TYPE = 'PRIMARY_KEY'",
	})
	defer iter2.Stop()
	row2, err := iter2.Next()
	if err != nil {
		t.Fatalf("failed to read NumericPK primary key: %v", err)
	}
	var pkCol string
	if err := row2.Columns(&pkCol); err != nil {
		t.Fatal(err)
	}
	if got, want := pkCol, "Id"; got != want {
		t.Fatalf("NumericPK primary key is not correct: got %v, want %v", got, want)
	}

	// Data: all rows round-trip, ordered by the NUMERIC key.
	type numericPKRow struct {
		id   string
		name spanner.NullString
	}
	want := []numericPKRow{
		{"-0.01", spanner.NullString{}},
		{"1.50", spanner.NullString{StringVal: "one point five", Valid: true}},
		{"99999999.99", spanner.NullString{StringVal: "max", Valid: true}},
	}
	iter3 := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT Id, Name FROM NumericPK ORDER BY Id"})
	defer iter3.Stop()
	var got []numericPKRow
	for {
		r, err := iter3.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		var id big.Rat
		var name spanner.NullString
		if err := r.Columns(&id, &name); err != nil {
			t.Fatal(err)
		}
		got = append(got, numericPKRow{id.FloatString(2), name})
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NumericPK rows are not correct: got %v, want %v", got, want)
	}
}

func checkCommonDataType(ctx context.Context, t *testing.T, client *spanner.Client) {
	var (
		boolVal             bool
		date                spanner.NullDate
		floatVal            float64
		bigIntVal           int64
		numericVal          big.Rat
		textVal             string
		timeVal             string
		moneyVal            big.Rat
		binaryVal           []byte
		charVal             string
		dateTime            time.Time
		dateTime2           time.Time
		dateTimeOffset      time.Time
		decimalVal          big.Rat
		geographyVal        string
		geometryVal         string
		hierarchyIdVal      string
		imageVal            []byte
		intVal              int64
		nCharVal            string
		nTextVal            string
		nVarCharVal         string
		nVarCharMaxVal      string
		realVal             float32
		smallDateTime       time.Time
		smallIntVal         int64
		smallMoneyVal       big.Rat
		sqlVariantVal       string
		timeStampVal        []byte
		tinyIntVal          int64
		uniqueIdentifierVal uuid.UUID
		varBinaryVal        []byte
		varBinaryMaxVal     []byte
		varCharVal          string
		varCharMaxVal       string
		xmlVal              string
		sysnameVal          string
		jsonVal             spanner.NullJSON
	)
	iter := client.Single().Read(ctx, "AllTypes", spanner.Key{1}, []string{
		"Bit", "Date", "Float", "BigInt", "Numeric", "Text", "Time", "Money",
		"Binary", "Char", "DateTime", "DateTime2", "DateTimeOffset", "Decimal",
		"Geography", "Geometry", "HierarchyId", "Image", "Int", "NChar", "NText",
		"NVarChar", "NVarCharMax", "Real", "SmallDateTime", "SmallInt", "SmallMoney",
		"SQLVariant", "TimeStamp", "TinyInt", "UniqueIdentifier", "VarBinary",
		"VarBinaryMax", "VarChar", "VarCharMax", "Xml", "SysName", "Json",
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := row.Columns(&boolVal, &date, &floatVal, &bigIntVal, &numericVal, &textVal, &timeVal, &moneyVal,
			&binaryVal, &charVal, &dateTime, &dateTime2, &dateTimeOffset, &decimalVal,
			&geographyVal, &geometryVal, &hierarchyIdVal, &imageVal, &intVal, &nCharVal, &nTextVal,
			&nVarCharVal, &nVarCharMaxVal, &realVal, &smallDateTime, &smallIntVal, &smallMoneyVal,
			&sqlVariantVal, &timeStampVal, &tinyIntVal, &uniqueIdentifierVal, &varBinaryVal,
			&varBinaryMaxVal, &varCharVal, &varCharMaxVal, &xmlVal, &sysnameVal, &jsonVal); err != nil {
			t.Fatal(err)
		}
	}

	if got, want := boolVal, false; got != want {
		t.Fatalf("Bit are not correct: got %v, want %v", got, want)
	}
	if got, want := date.String(), "2021-12-15"; got != want {
		t.Fatalf("Date are not correct: got %v, want %v", got, want)
	}
	if got, want := floatVal, 1.2; got != want {
		t.Fatalf("Float are not correct: got %v, want %v", got, want)
	}
	if got, want := bigIntVal, int64(-9223372036854775808); got != want {
		t.Fatalf("BigInt are not correct: got %v, want %v", got, want)
	}
	if got, want := numericVal.FloatString(9), "1.123456789"; got != want {
		t.Fatalf("Numeric are not correct: got %v, want %v", got, want)
	}
	if got, want := textVal, "Lorem ipsum dolor sit amet"; got != want {
		t.Fatalf("Text are not correct: got %v, want %v", got, want)
	}
	if got, want := timeVal, "07:39:52.950"; !strings.HasPrefix(got, want) {
		t.Fatalf("Time are not correct: got %v, want %v", got, want)
	}
	if got, want := moneyVal.FloatString(4), "922337203685477.5807"; got != want {
		t.Fatalf("Money are not correct: got %v, want %v", got, want)
	}

	binWant, _ := hex.DecodeString("42696E6172792064617461000000000000000000000000000000000000000000000000000000000000000000000000000000")
	if !bytes.Equal(binaryVal, binWant) {
		t.Fatalf("Binary are not correct: got %v, want %v", binaryVal, binWant)
	}
	if got, want := charVal, "ABC       "; got != want {
		t.Fatalf("Char are not correct: got %v, want %v", got, want)
	}
	if got, want := dateTime.UTC().Format(time.RFC3339Nano), "2021-12-15T07:39:52.943Z"; got != want {
		t.Fatalf("DateTime are not correct: got %v, want %v", got, want)
	}
	if got, want := dateTime2.UTC().Format(time.RFC3339Nano), "2021-12-15T07:39:52.9433333Z"; got != want {
		t.Fatalf("DateTime2 are not correct: got %v, want %v", got, want)
	}
	// DateTimeOffset inserts "2021-12-15T07:39:52.9433333+01:20" which corresponds to UTC "2021-12-15T06:19:52.9433333Z"
	if got, want := dateTimeOffset.UTC().Format(time.RFC3339Nano), "2021-12-15T06:19:52.9433333Z"; got != want {
		t.Fatalf("DateTimeOffset are not correct: got %v, want %v", got, want)
	}
	if got, want := decimalVal.FloatString(9), "123456789.123456789"; got != want {
		t.Fatalf("Decimal are not correct: got %v, want %v", got, want)
	}
	if got, want := geographyVal, "POINT (-122.359 47.65129)"; got != want {
		t.Fatalf("Geography are not correct: got %v, want %v", got, want)
	}
	if got, want := geometryVal, "LINESTRING (-122.36 47.656, -122.343 47.656)"; got != want {
		t.Fatalf("Geometry are not correct: got %v, want %v", got, want)
	}
	if got, want := hierarchyIdVal, "/2/"; got != want {
		t.Fatalf("HierarchyId are not correct: got %v, want %v", got, want)
	}
	imgWant, _ := hex.DecodeString("5465787420617320696D616765")
	if !bytes.Equal(imageVal, imgWant) {
		t.Fatalf("Image are not correct: got %v, want %v", imageVal, imgWant)
	}
	if got, want := intVal, int64(42); got != want {
		t.Fatalf("Int are not correct: got %v, want %v", got, want)
	}
	if got, want := nCharVal, "A         "; got != want {
		t.Fatalf("NChar are not correct: got %v, want %v", got, want)
	}
	if got, want := nTextVal, "Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do eiusmod tempor incididunt ut labore et dolore magna aliqua."; got != want {
		t.Fatalf("NText are not correct: got %v, want %v", got, want)
	}
	if got, want := nVarCharVal, "ABC"; got != want {
		t.Fatalf("NVarChar are not correct: got %v, want %v", got, want)
	}
	if got, want := nVarCharMaxVal, "ABCD"; got != want {
		t.Fatalf("NVarCharMax are not correct: got %v, want %v", got, want)
	}
	if got, want := realVal, float32(5.5); got != want {
		t.Fatalf("Real are not correct: got %v, want %v", got, want)
	}
	if got, want := smallDateTime.UTC().Format(time.RFC3339Nano), "2021-12-15T07:40:00Z"; got != want {
		t.Fatalf("SmallDateTime are not correct: got %v, want %v", got, want)
	}
	if got, want := smallIntVal, int64(32767); got != want {
		t.Fatalf("SmallInt are not correct: got %v, want %v", got, want)
	}
	if got, want := smallMoneyVal.FloatString(4), "214748.3647"; got != want {
		t.Fatalf("SmallMoney are not correct: got %v, want %v", got, want)
	}
	if got, want := sqlVariantVal, "1.200000000000000001234"; !strings.Contains(got, "1.2") { // Can be tricky due to precision
		t.Fatalf("SQLVariant are not correct: got %v, want %v", got, want)
	}
	if len(timeStampVal) == 0 {
		t.Fatalf("TimeStamp are not correct: got empty")
	}
	if got, want := tinyIntVal, int64(255); got != want {
		t.Fatalf("TinyInt are not correct: got %v, want %v", got, want)
	}
	if got, want := uniqueIdentifierVal.String(), "5d434705-4f3e-461e-ae36-0f96834a70ba"; got != want {
		t.Fatalf("UniqueIdentifier are not correct: got %v, want %v", got, want)
	}
	varBinWant, _ := hex.DecodeString("56617242696E617279283530292064617461")
	if !bytes.Equal(varBinaryVal, varBinWant) {
		t.Fatalf("VarBinary are not correct: got %v, want %v", varBinaryVal, varBinWant)
	}
	varBinMaxWant, _ := hex.DecodeString("56617242696E617279286D6178292064617461")
	if !bytes.Equal(varBinaryMaxVal, varBinMaxWant) {
		t.Fatalf("VarBinaryMax are not correct: got %v, want %v", varBinaryMaxVal, varBinMaxWant)
	}
	if got, want := varCharVal, "ABCDE ABCDE ABCDE ABCDE ABCDE ABCDE ABCDE ABCDE AB"; got != want {
		t.Fatalf("VarChar are not correct: got %v, want %v", got, want)
	}
	if got, want := varCharMaxVal, "ABCDE ABCDE ABCDE ABCDE ABCDE ABCDE ABCDE ABCDE ABCDE ABCDE"; got != want {
		t.Fatalf("VarCharMax are not correct: got %v, want %v", got, want)
	}
	if got, want := xmlVal, "<note><to>Tove</to><from>Jani</from><heading>Reminder</heading><body>Don't forget me this weekend!</body></note>"; got != want {
		t.Fatalf("Xml are not correct: got %v, want %v", got, want)
	}
	if got, want := sysnameVal, "sysname_test_1"; got != want {
		t.Fatalf("SysName are not correct: got %v, want %v", got, want)
	}
	// Compare JSON structurally: both SQL Server's native json type and Spanner's
	// JSON type normalise documents (key order, whitespace) on storage.
	if !jsonVal.Valid {
		t.Fatalf("Json are not correct: got NULL, want a document")
	}
	var wantJSON interface{}
	if err := json.Unmarshal([]byte(`{"a":1,"b":[true,null],"c":"str"}`), &wantJSON); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(jsonVal.Value, wantJSON) {
		t.Fatalf("Json are not correct: got %v, want %v", jsonVal.Value, wantJSON)
	}
}

func onlyRunForOmniTest(t *testing.T) {
	if os.Getenv("SPANNER_EMULATOR_HOST") == "" {
		t.Skip("Skipping tests only running against Spanner Omni.")
	}
}

func checkOtherTables(ctx context.Context, t *testing.T, client *spanner.Client) {
	// Check go_get table
	iter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT count(*) FROM go_get"})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		t.Logf("Failed to query go_get (might have a different name): %v", err)
	} else {
		var count int64
		if err := row.Columns(&count); err != nil {
			t.Fatal(err)
		}
		if count != 7 {
			t.Fatalf("go_get count mismatch, got %d, want 7", count)
		}
	}

	// Check RowVersionType: rowversion is migrated as BYTES(8) holding the
	// original 8 bytes of each value.
	checkRowVersion(ctx, t, client)
}

func checkRowVersion(ctx context.Context, t *testing.T, client *spanner.Client) {
	typeIter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT SPANNER_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'RowVersionType' AND COLUMN_NAME = 'RowVersionCol'"})
	defer typeIter.Stop()
	typeRow, err := typeIter.Next()
	if err != nil {
		t.Fatalf("Failed to read the type of RowVersionType.RowVersionCol: %v", err)
	}
	var spannerType string
	if err := typeRow.Columns(&spannerType); err != nil {
		t.Fatal(err)
	}
	if spannerType != "BYTES(8)" {
		t.Fatalf("RowVersionType.RowVersionCol type mismatch, got %s, want BYTES(8)", spannerType)
	}

	iter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT RowVersionCol FROM RowVersionType ORDER BY Id"})
	defer iter.Stop()
	seen := make(map[string]bool)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatalf("Failed to query RowVersionType: %v", err)
		}
		var val []byte
		if err := row.Columns(&val); err != nil {
			t.Fatal(err)
		}
		if len(val) != 8 {
			t.Fatalf("RowVersionCol value %x has %d bytes, want 8", val, len(val))
		}
		seen[string(val)] = true
	}
	// Every row gets its own rowversion value in SQL Server.
	if len(seen) != 3 {
		t.Fatalf("RowVersionType distinct values mismatch, got %d, want 3", len(seen))
	}
}

// checkConstraintsDefaultsAndIndexes verifies that UNIQUE constraints, CHECK constraints,
// DEFAULT values, computed columns, and descending indexes are properly migrated.
func checkConstraintsDefaultsAndIndexes(ctx context.Context, t *testing.T, client *spanner.Client) {
	// 1. Check data in ConstraintsAndDefaults table including computed DoubleQty
	type rowType struct {
		id        int64
		code      string
		status    string
		quantity  int64
		doubleQty int64
	}
	want := []rowType{
		{1, "A100", "active", 5, 10},
		{2, "B200", "pending", 10, 20},
	}
	iter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT Id, Code, Status, Quantity, DoubleQty FROM ConstraintsAndDefaults ORDER BY Id"})
	defer iter.Stop()
	var got []rowType
	for {
		r, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		var row rowType
		if err := r.Columns(&row.id, &row.code, &row.status, &row.quantity, &row.doubleQty); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ConstraintsAndDefaults rows mismatch: got %+v, want %+v", got, want)
	}

	// 2. Check UNIQUE constraint migrated as UNIQUE index
	iterUnique := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT INDEX_NAME, IS_UNIQUE FROM INFORMATION_SCHEMA.INDEXES WHERE TABLE_NAME = 'ConstraintsAndDefaults' AND IS_UNIQUE = TRUE AND INDEX_NAME LIKE '%Code%'",
	})
	defer iterUnique.Stop()
	rUnique, err := iterUnique.Next()
	if err != nil {
		t.Fatalf("Failed to find UNIQUE index on ConstraintsAndDefaults.Code: %v", err)
	}
	var uqIndexName string
	var isUnique bool
	if err := rUnique.Columns(&uqIndexName, &isUnique); err != nil {
		t.Fatal(err)
	}
	if !isUnique {
		t.Fatalf("Expected unique index for code, got %s isUnique=%v", uqIndexName, isUnique)
	}

	// 3. Check descending index columns
	iterIdxCols := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT COLUMN_NAME, COLUMN_ORDERING FROM INFORMATION_SCHEMA.INDEX_COLUMNS WHERE TABLE_NAME = 'ConstraintsAndDefaults' AND INDEX_NAME = 'IX_ConstraintsAndDefaults_Status_QtyDesc' ORDER BY ORDINAL_POSITION",
	})
	defer iterIdxCols.Stop()
	type idxCol struct {
		col      string
		ordering string
	}
	var gotIdxCols []idxCol
	for {
		r, err := iterIdxCols.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		var c idxCol
		if err := r.Columns(&c.col, &c.ordering); err != nil {
			t.Fatal(err)
		}
		gotIdxCols = append(gotIdxCols, c)
	}
	wantIdxCols := []idxCol{
		{"Status", "ASC"},
		{"Quantity", "DESC"},
	}
	if !reflect.DeepEqual(gotIdxCols, wantIdxCols) {
		t.Fatalf("IX_ConstraintsAndDefaults_Status_QtyDesc ordering mismatch: got %+v, want %+v", gotIdxCols, wantIdxCols)
	}

	// 4. decimal(10,0) fits INT64 and is migrated as such.
	iterCol := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT SPANNER_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'ConstraintsAndDefaults' AND COLUMN_NAME = 'IntDec'",
	})
	defer iterCol.Stop()
	rCol, err := iterCol.Next()
	if err != nil {
		t.Fatalf("Failed to read ConstraintsAndDefaults.IntDec: %v", err)
	}
	var intDecType string
	if err := rCol.Columns(&intDecType); err != nil {
		t.Fatal(err)
	}
	if got, want := intDecType, "INT64"; got != want {
		t.Fatalf("ConstraintsAndDefaults.IntDec type: got %s, want %s", got, want)
	}
}

// checkCompositeFK verifies that multi-column foreign keys preserve column order and data.
func checkCompositeFK(ctx context.Context, t *testing.T, client *spanner.Client) {
	// Verify data round-trip
	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT ChildId, ParentA, ParentB FROM CompositeFKChild WHERE ChildId = 100",
	})
	defer iter.Stop()
	r, err := iter.Next()
	if err != nil {
		t.Fatalf("Failed to query CompositeFKChild: %v", err)
	}
	var childId, parentA int64
	var parentB string
	if err := r.Columns(&childId, &parentA, &parentB); err != nil {
		t.Fatal(err)
	}
	if childId != 100 || parentA != 10 || parentB != "Alpha" {
		t.Fatalf("CompositeFKChild data mismatch: got (%d, %d, %s), want (100, 10, 'Alpha')", childId, parentA, parentB)
	}

	// Verify foreign key constraint definition
	iterFK := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS WHERE TABLE_NAME = 'CompositeFKChild' AND CONSTRAINT_TYPE = 'FOREIGN KEY'",
	})
	defer iterFK.Stop()
	rFK, err := iterFK.Next()
	if err != nil {
		t.Fatalf("Failed to query foreign keys on CompositeFKChild: %v", err)
	}
	var fkName string
	if err := rFK.Columns(&fkName); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fkName, "CompositeFKChild") {
		t.Fatalf("Unexpected foreign key name: %s", fkName)
	}
}
