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

package postgres_test

import (
	"context"
	"flag"
	"fmt"
	"io/ioutil"
	"log"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/utils"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/testing/common"
	"github.com/stretchr/testify/assert"
	"google.golang.org/api/iterator"
	databasepb "google.golang.org/genproto/googleapis/spanner/admin/database/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

func TestIntegration_PGDUMP_SchemaAndDataSubcommand(t *testing.T) {
	onlyRunForOmniTest(t)
	t.Parallel()

	tmpdir := prepareIntegrationTest(t)
	defer os.RemoveAll(tmpdir)

	now := time.Now()
	g := utils.GetUtilInfoImpl{}
	dbName, _ := g.GetDatabaseName(constants.PGDUMP, now)
	dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)

	dataFilepath := "../../test_data/pg_dump.test.out"
	filePrefix := filepath.Join(tmpdir, dbName)

	args := fmt.Sprintf("schema-and-data -prefix %s -source=postgres -target-profile='instance=%s,dbName=%s,project=%s' < %s", filePrefix, instanceID, dbName, projectID, dataFilepath)
	err := common.RunCommand(args, projectID)
	if err != nil {
		t.Fatal(err)
	}
	// Drop the database later.
	defer dropDatabase(t, dbURI)

	checkResults(t, dbURI)
}

func TestIntegration_PGDUMP_SchemaSubcommand(t *testing.T) {
	for _, d := range []string{"google_standard_sql", "postgresql"} {
		dialect := d
		t.Run(dialect, func(t *testing.T) {
			onlyRunForOmniTest(t)
			t.Parallel()

			tmpdir := prepareIntegrationTest(t)
			defer os.RemoveAll(tmpdir)
			now := time.Now()
			g := utils.GetUtilInfoImpl{}
			dbName, _ := g.GetDatabaseName(constants.PGDUMP, now)
			dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)

			dataFilepath := "../../test_data/pg_dump.test.out"

			args := fmt.Sprintf("schema -source=pg -target-profile='instance=%s,dbName=%s,dialect=%s,project=%s' < %s", instanceID, dbName, dialect, projectID, dataFilepath)
			err := common.RunCommand(args, projectID)
			if err != nil {
				t.Fatal(err)
			}
			// Drop the database later.
			defer dropDatabase(t, dbURI)

			checkSerialForDbURI(ctx, t, dbURI, ExpectedIdentityOptions{})
		})
	}
}

func TestIntegration_POSTGRES_SchemaAndDataSubcommand(t *testing.T) {
	onlyRunForOmniTest(t)
	t.Parallel()

	tmpdir := prepareIntegrationTest(t)
	defer os.RemoveAll(tmpdir)

	now := time.Now()
	g := utils.GetUtilInfoImpl{}
	dbName, _ := g.GetDatabaseName(constants.POSTGRES, now)
	dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)
	filePrefix := filepath.Join(tmpdir, dbName)

	args := fmt.Sprintf("schema-and-data -prefix %s -source=postgres -target-profile='instance=%s,dbName=%s,project=%s'", filePrefix, instanceID, dbName, projectID)
	err := common.RunCommand(args, projectID)
	if err != nil {
		t.Fatal(err)
	}
	// Drop the database later.
	defer dropDatabase(t, dbURI)

	checkResults(t, dbURI)
}

func TestIntegration_POSTGRES_SchemaSubcommand(t *testing.T) {
	onlyRunForOmniTest(t)
	t.Parallel()

	tmpdir := prepareIntegrationTest(t)
	defer os.RemoveAll(tmpdir)
	now := time.Now()
	g := utils.GetUtilInfoImpl{}
	dbName, _ := g.GetDatabaseName(constants.POSTGRES, now)
	dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)
	filePrefix := filepath.Join(tmpdir, dbName)

	args := fmt.Sprintf("schema -prefix %s -source=postgres -target-profile='instance=%s,dbName=%s,project=%s'", filePrefix, instanceID, dbName, projectID)
	err := common.RunCommand(args, projectID)
	if err != nil {
		t.Fatal(err)
	}

	defer dropDatabase(t, dbURI)

	checkSerialForDbURI(ctx, t, dbURI, ExpectedIdentityOptions{})
}

func TestIntegration_PGDUMP_ForeignKeyActionMigration(t *testing.T) {
	onlyRunForOmniTest(t)
	t.Parallel()

	tmpdir := prepareIntegrationTest(t)
	defer os.RemoveAll(tmpdir)

	now := time.Now()
	g := utils.GetUtilInfoImpl{}
	dbName, _ := g.GetDatabaseName(constants.PGDUMP, now)
	dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)

	dataFilepath := "../../test_data/pg_dump.test.out"
	filePrefix := filepath.Join(tmpdir, dbName)

	args := fmt.Sprintf("schema-and-data -prefix %s -source=postgres -target-profile='instance=%s,dbName=%s,project=%s' < %s", filePrefix, instanceID, dbName, projectID, dataFilepath)
	err := common.RunCommand(args, projectID)
	if err != nil {
		t.Fatal(err)
	}
	// Drop the database later.
	defer dropDatabase(t, dbURI)

	checkForeignKeyActions(ctx, t, dbURI)
}

func TestIntegration_POSTGRES_ForeignKeyActionMigration(t *testing.T) {
	onlyRunForOmniTest(t)
	t.Parallel()

	tmpdir := prepareIntegrationTest(t)
	defer os.RemoveAll(tmpdir)

	now := time.Now()
	g := utils.GetUtilInfoImpl{}
	dbName, _ := g.GetDatabaseName(constants.POSTGRES, now)
	dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)
	filePrefix := filepath.Join(tmpdir, dbName)

	args := fmt.Sprintf("schema-and-data -prefix %s -source=postgres -target-profile='instance=%s,dbName=%s,project=%s'", filePrefix, instanceID, dbName, projectID)
	err := common.RunCommand(args, projectID)
	if err != nil {
		t.Fatal(err)
	}
	defer dropDatabase(t, dbURI)
	checkForeignKeyActions(ctx, t, dbURI)
}

func TestIntegration_POSTGRES_DefaultIdentityOptions(t *testing.T) {
	for _, d := range []string{"google_standard_sql", "postgresql"} {
		dialect := d
		t.Run(dialect, func(t *testing.T) {
			onlyRunForOmniTest(t)
			t.Parallel()

			tmpdir := prepareIntegrationTest(t)
			defer os.RemoveAll(tmpdir)

			now := time.Now()
			g := utils.GetUtilInfoImpl{}
			dbName, _ := g.GetDatabaseName(constants.POSTGRES, now)
			dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)
			filePrefix := filepath.Join(tmpdir, dbName)

			args := fmt.Sprintf("schema-and-data -prefix %s -source=postgres -target-profile='instance=%s,dbName=%s,project=%s,dialect=%s,defaultIdentitySkipRange=100-1000,defaultIdentityStartCounterWith=10'", filePrefix, instanceID, dbName, projectID, dialect)
			err := common.RunCommand(args, projectID)
			if err != nil {
				t.Fatal(err)
			}
			defer dropDatabase(t, dbURI)
			checkSerialForDbURI(ctx, t, dbURI, ExpectedIdentityOptions{StartCounterWith: "10", SkipRangeMin: "100", SkipRangeMax: "1000"})
		})
	}
}

func checkResults(t *testing.T, dbURI string) {
	// Make a query to check results.
	client, err := spanner.NewClient(ctx, dbURI)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	checkBigInt(ctx, t, client)
	checkTimestamps(ctx, t, client)
	checkCoreTypes(ctx, t, client)
	checkArrays(ctx, t, client)
	checkSerial(ctx, t, client, ExpectedIdentityOptions{})
}

func checkBigInt(ctx context.Context, t *testing.T, client *spanner.Client) {
	var quantity int64
	iter := client.Single().Read(ctx, "cart", spanner.Key{"31ad80e3-182b-42b0-a164-b4c7ea976ce4", "OLJCESPC7Z"}, []string{"quantity"})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := row.Columns(&quantity); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := quantity, int64(125); got != want {
		t.Fatalf("quantities are not correct: got %v, want %v", got, want)
	}
}

func checkTimestamps(ctx context.Context, t *testing.T, client *spanner.Client) {
	var ts, tsWithZone time.Time
	iter := client.Single().Read(ctx, "test", spanner.Key{4}, []string{"t", "tz"})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := row.Columns(&ts, &tsWithZone); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := ts.Format(time.RFC3339Nano), "2019-10-28T15:00:00.123457Z"; got != want {
		t.Fatalf("timestamp is not correct: got %v, want %v", got, want)
	}
	if got, want := tsWithZone.Format(time.RFC3339Nano), "2019-10-28T15:00:00.123457Z"; got != want {
		t.Fatalf("timestamp with time zone is not correct: got %v, want %v", got, want)
	}
}

func checkCoreTypes(ctx context.Context, t *testing.T, client *spanner.Client) {
	var boolVal bool
	var bytesVal []byte
	var date spanner.NullDate
	var floatVal float64
	var intVal int64
	var numericVal big.Rat
	var stringVal string
	iter := client.Single().Read(ctx, "test2", spanner.Key{1}, []string{"a", "b", "c", "d", "e", "f", "g"})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := row.Columns(&boolVal, &bytesVal, &date, &floatVal, &intVal, &numericVal, &stringVal); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := boolVal, true; got != want {
		t.Fatalf("bool value is not correct: got %v, want %v", got, want)
	}
	if got, want := string(bytesVal), "\x00\x01\x02\x03ޭ\xbe\xef"; got != want {
		t.Fatalf("bytes are not correct: got %v, want %v", got, want)
	}
	if got, want := date.String(), "2019-10-28"; got != want {
		t.Fatalf("date is not correct: got %v, want %v", got, want)
	}
	if got, want := floatVal, 99.9; got != want {
		t.Fatalf("float value is not correct: got %v, want %v", got, want)
	}
	if got, want := intVal, int64(42); got != want {
		t.Fatalf("int value is not correct: got %v, want %v", got, want)
	}
	if got, want := spanner.NumericString(&numericVal), "1234567890123456789012345678.123456789"; got != want {
		t.Fatalf("numeric value is not correct: got %v, want %v", got, want)
	}
	if got, want := stringVal, "hi"; got != want {
		t.Fatalf("string value is not correct: got %v, want %v", got, want)
	}
}

func checkArrays(ctx context.Context, t *testing.T, client *spanner.Client) {
	var ints string
	var strs string
	iter := client.Single().Read(ctx, "test3", spanner.Key{1}, []string{"a", "b"})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := row.Columns(&ints, &strs); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := ints, "{1,2,3}"; !reflect.DeepEqual(got, want) {
		t.Fatalf("integer array is not correct: got %v, want %v", got, want)
	}
	if got, want := strs, "{1,nice,foo}"; !reflect.DeepEqual(got, want) {
		t.Fatalf("string array is not correct: got %v, want %v", got, want)
	}
}

type ExpectedIdentityOptions struct {
	SkipRangeMin string
	SkipRangeMax string
	StartCounterWith string
}

func checkSerialForDbURI(ctx context.Context, t *testing.T, dbURI string, expectedIdentityOptions ExpectedIdentityOptions) {
	client, err := spanner.NewClient(ctx, dbURI)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	checkSerial(ctx, t, client, expectedIdentityOptions)
}

func checkSerial(ctx context.Context, t *testing.T, client *spanner.Client, expectedIdentityOptions ExpectedIdentityOptions) {
	stmt := spanner.Statement{SQL: `SELECT IS_IDENTITY, IDENTITY_GENERATION, IDENTITY_KIND, IDENTITY_START_WITH_COUNTER, IDENTITY_SKIP_RANGE_MIN, IDENTITY_SKIP_RANGE_MAX FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'test' AND COLUMN_NAME = 'id'`}
	iter := client.Single().Query(ctx, stmt)
	defer iter.Stop()
	row, _ := iter.Next()

	var isIdentity, identityGeneration, identityKind, startCounterWith, skipRangeMin, skipRangeMax string
	row.Columns(&isIdentity, &identityGeneration, &identityKind, &startCounterWith, &skipRangeMin, &skipRangeMax)

	assert.Equal(t, "YES", isIdentity)
	assert.Equal(t, "BY DEFAULT", identityGeneration)
	assert.Equal(t, "BIT_REVERSED_POSITIVE_SEQUENCE", identityKind)
	assert.Equal(t, expectedIdentityOptions.StartCounterWith, startCounterWith)
	assert.Equal(t, expectedIdentityOptions.SkipRangeMin, skipRangeMin)
	assert.Equal(t, expectedIdentityOptions.SkipRangeMax, skipRangeMax)
}

func checkForeignKeyActions(ctx context.Context, t *testing.T, dbURI string) {
	client, err := spanner.NewClient(ctx, dbURI)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// Verifying that the row to be deleted exists in parent - otherwise testing would be incorrect
	stmt := spanner.Statement{SQL: `SELECT * FROM products WHERE productid = '1YMWWN1N4O'`}
	iter := client.Single().Query(ctx, stmt)
	defer iter.Stop()
	row, _ := iter.Next()
	assert.NotNil(t, row, "Expected rows with product_id \"1YMWWN1N4O\" in table 'products'")

	// Deleting row from parent table in Spanner DB
	mutation := spanner.Delete("products", spanner.Key{"1YMWWN1N4O"})
	_, err = client.Apply(ctx, []*spanner.Mutation{mutation})
	if err != nil {
		t.Fatalf("Failed to delete row: %v", err)
	}

	// Testing ON DELETE NO ACTION - row shouldn't have been deleted in parent and child
	stmt = spanner.Statement{SQL: `SELECT * FROM products WHERE productid = '1YMWWN1N4O'`}
	iter = client.Single().Query(ctx, stmt)
	defer iter.Stop()
	row, _ = iter.Next()
	assert.NotNil(t, row, "Expected rows in table 'products' with productid '1YMWWN1N4O' to still exist")

	stmt = spanner.Statement{SQL: `SELECT * FROM cart WHERE productid = '1YMWWN1N4O'`}
	iter = client.Single().Query(ctx, stmt)
	defer iter.Stop()
	row, err = iter.Next()
	assert.NotNil(t, row, "Expected rows in table 'cart' with productid '1YMWWN1N4O' to still exist")
}

// TestIntegration_PGDUMP_GeneratedColumnsAndDefaults checks generated columns
// and defaults in both dialects.
func TestIntegration_PGDUMP_GeneratedColumnsAndDefaults(t *testing.T) {
	// Spanner rejects these defaults, which would fail the whole migration.
	notWantDDL := []string{
		"DEFAULT ('9000000000')",
		"DEFAULT ('-7')",
		"DEFAULT (NULL)",
	}

	tests := []struct {
		dialect string
		wantDDL []string
		// Only the PostgreSQL dialect accepts id::text and '2020-01-01'::date.
		wantInvalidGC spanner.NullString
		wantDate      spanner.NullDate
	}{
		{
			dialect: "google_standard_sql",
			wantDDL: []string{
				"`valid_gc` INT64 AS ((col1 + col2)) STORED",
				// id::text is not valid GoogleSQL, so this becomes a plain column.
				"`invalid_gc` STRING(50),",
				"`invalid_gc_a` INT64 NOT NULL ,",
				"`invalid_gc_b` INT64 NOT NULL ,",
				"`valid_pk_gc` INT64 NOT NULL  AS ((col1 + 1)) STORED,",
				"`valid_pk` INT64 NOT NULL ,",
				"`d_int` INT64 DEFAULT (42),",
				// '9000000000'::bigint loses both the cast and the quotes.
				"`d_bigint` INT64 DEFAULT (9000000000),",
				"`d_neg` INT64 DEFAULT (-7),",
				"`d_str` STRING(20) DEFAULT ('NEW'),",
				"`d_bool` BOOL DEFAULT (CAST(true AS BOOL)),",
				"`d_numeric` NUMERIC DEFAULT (CAST(3.14 AS NUMERIC)),",
				// '2020-01-01'::date is not valid GoogleSQL, so the default is dropped.
				"`d_date` DATE,",
				"`d_null` INT64,",
			},
			wantInvalidGC: spanner.NullString{},
			wantDate:      spanner.NullDate{},
		},
		{
			dialect: "postgresql",
			wantDDL: []string{
				`"valid_gc" INT8 GENERATED ALWAYS AS ((col1 + col2)) STORED`,
				`"invalid_gc" VARCHAR(50) GENERATED ALWAYS AS ((id::text || name)) STORED`,
				`"invalid_gc_a" INT8 NOT NULL ,`,
				`"invalid_gc_b" INT8 NOT NULL ,`,
				`"valid_pk_gc" INT8 NOT NULL  GENERATED ALWAYS AS ((col1 + 1)) STORED,`,
				`"valid_pk" INT8 NOT NULL ,`,
				`"d_int" INT8 DEFAULT (42),`,
				`"d_bigint" INT8 DEFAULT (9000000000),`,
				`"d_neg" INT8 DEFAULT (-7),`,
				`"d_str" VARCHAR(20) DEFAULT ('NEW'),`,
				`"d_bool" BOOL DEFAULT (CAST(true AS BOOL)),`,
				`"d_numeric" NUMERIC DEFAULT (CAST(3.14 AS NUMERIC)),`,
				`"d_date" DATE DEFAULT ('2020-01-01'::date),`,
				`"d_null" INT8,`,
			},
			wantInvalidGC: spanner.NullString{StringVal: "1abc", Valid: true},
			wantDate:      spanner.NullDate{Date: civil.Date{Year: 2020, Month: time.January, Day: 1}, Valid: true},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.dialect, func(t *testing.T) {
			onlyRunForOmniTest(t)
			t.Parallel()

			tmpdir := prepareIntegrationTest(t)
			defer os.RemoveAll(tmpdir)

			g := utils.GetUtilInfoImpl{}
			dbName, _ := g.GetDatabaseName(constants.PGDUMP, time.Now())
			dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)
			filePrefix := filepath.Join(tmpdir, dbName)
			dumpFilePath := "../../test_data/postgres_generated_column.sql"

			args := fmt.Sprintf("schema-and-data -prefix %s -source=postgres -target-profile='instance=%s,dbName=%s,project=%s,dialect=%s' < %s",
				filePrefix, instanceID, dbName, projectID, tc.dialect, dumpFilePath)
			if err := common.RunCommand(args, projectID); err != nil {
				t.Fatal(err)
			}
			defer dropDatabase(t, dbURI)

			content, err := ioutil.ReadFile(fmt.Sprintf("%s.schema.ddl.txt", filePrefix))
			if err != nil {
				t.Fatalf("failed to read DDL file: %v", err)
			}
			ddl := string(content)
			for _, want := range tc.wantDDL {
				assert.Contains(t, ddl, want, "DDL: %s", ddl)
			}
			for _, notWant := range notWantDDL {
				assert.NotContains(t, ddl, notWant, "DDL: %s", ddl)
			}

			checkGeneratedColumnsAndDefaults(t, dbURI, tc.wantInvalidGC, tc.wantDate)
		})
	}
}

// checkGeneratedColumnsAndDefaults reads back values that only Spanner could
// have filled in, since the dump does not copy generated or defaulted columns.
func checkGeneratedColumnsAndDefaults(t *testing.T, dbURI string, wantInvalidGC spanner.NullString, wantDate spanner.NullDate) {
	client, err := spanner.NewClient(ctx, dbURI)
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT valid_gc, invalid_gc FROM test_generated_columns WHERE id = 1"})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		t.Fatalf("failed to read test_generated_columns: %v", err)
	}
	var validGC int64
	var invalidGC spanner.NullString
	if err := row.Columns(&validGC, &invalidGC); err != nil {
		t.Fatalf("failed to parse test_generated_columns: %v", err)
	}
	assert.Equal(t, int64(30), validGC, "valid_gc should be computed by Spanner as col1+col2")
	assert.Equal(t, wantInvalidGC, invalidGC)

	iter2 := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT valid_pk_gc FROM test_generated_columns_valid_pk WHERE valid_pk = 100"})
	defer iter2.Stop()
	row, err = iter2.Next()
	if err != nil {
		t.Fatalf("failed to read test_generated_columns_valid_pk: %v", err)
	}
	var validPkGC int64
	if err := row.Column(0, &validPkGC); err != nil {
		t.Fatalf("failed to parse test_generated_columns_valid_pk: %v", err)
	}
	assert.Equal(t, int64(11), validPkGC, "a generated column in the primary key should still be computed")

	iter3 := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT d_int, d_bigint, d_neg, d_str, d_bool, d_date, d_null FROM test_default_values WHERE id = 1"})
	defer iter3.Stop()
	row, err = iter3.Next()
	if err != nil {
		t.Fatalf("failed to read test_default_values: %v", err)
	}
	var dInt, dBigint, dNeg int64
	var dStr string
	var dBool bool
	var dDate spanner.NullDate
	var dNull spanner.NullInt64
	if err := row.Columns(&dInt, &dBigint, &dNeg, &dStr, &dBool, &dDate, &dNull); err != nil {
		t.Fatalf("failed to parse test_default_values: %v", err)
	}
	assert.Equal(t, int64(42), dInt)
	assert.Equal(t, int64(9000000000), dBigint)
	assert.Equal(t, int64(-7), dNeg)
	assert.Equal(t, "NEW", dStr)
	assert.True(t, dBool)
	assert.Equal(t, wantDate, dDate)
	assert.Equal(t, spanner.NullInt64{}, dNull, "DEFAULT NULL should leave the column null")
}

func onlyRunForOmniTest(t *testing.T) {
	if os.Getenv("SPANNER_EMULATOR_HOST") == "" {
		t.Skip("Skipping tests only running against Spanner Omni.")
	}
}

// TestIntegration_PGDUMP_NumericFKAndIndexes verifies end-to-end schema+data
// migration for FK type reconciliation and PostgreSQL NUMERIC index handling
// (#1430, #1446, #1464, #1466, #1478, #1486) in both GoogleSQL and PostgreSQL
// dialects. Runs against Spanner Omni (CI) when SPANNER_EMULATOR_HOST is set,
// or against real Cloud Spanner when SPANNER_MIGRATION_TOOL_RUN_E2E_TESTS is set.
func TestIntegration_PGDUMP_NumericFKAndIndexes(t *testing.T) {
	if os.Getenv("SPANNER_EMULATOR_HOST") == "" && os.Getenv("SPANNER_MIGRATION_TOOL_RUN_E2E_TESTS") == "" {
		t.Skip("Skipping integration test: set SPANNER_EMULATOR_HOST (Omni) or SPANNER_MIGRATION_TOOL_RUN_E2E_TESTS=true (real Spanner).")
	}
	t.Parallel()

	tests := []struct {
		dialect                string
		wantPricesIndexInDB    bool
		wantSkippedIndexReport bool
	}{
		{
			dialect:                "google_standard_sql",
			wantPricesIndexInDB:    true,
			wantSkippedIndexReport: false,
		},
		{
			dialect:                "postgresql",
			wantPricesIndexInDB:    false,
			wantSkippedIndexReport: true,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.dialect, func(t *testing.T) {
			t.Parallel()

			tmpdir := prepareIntegrationTest(t)
			defer os.RemoveAll(tmpdir)

			g := utils.GetUtilInfoImpl{}
			dbName, _ := g.GetDatabaseName(constants.PGDUMP, time.Now())
			dbURI := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbName)
			filePrefix := filepath.Join(tmpdir, dbName)
			dumpFilePath := "../../test_data/postgres_numeric_fk_index.sql"

			args := fmt.Sprintf("schema-and-data -prefix %s -source=postgres -target-profile='instance=%s,dbName=%s,project=%s,dialect=%s' < %s",
				filePrefix, instanceID, dbName, projectID, tc.dialect, dumpFilePath)
			// Register cleanup before RunCommand so a failure after CreateDatabase does not leak the DB.
			defer func() {
				dropCtx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
				defer cancel()
				if err := databaseAdmin.DropDatabase(dropCtx, &databasepb.DropDatabaseRequest{Database: dbURI}); err != nil && status.Code(err) != codes.NotFound {
					t.Errorf("failed to drop testing database %v: %v", dbURI, err)
				}
			}()
			if err := common.RunCommand(args, projectID); err != nil {
				t.Fatal(err)
			}

			checkNumericFKAndIndexResults(t, dbURI, filePrefix, tc.wantPricesIndexInDB, tc.wantSkippedIndexReport)
		})
	}
}

func checkNumericFKAndIndexResults(t *testing.T, dbURI, filePrefix string, wantPricesIndexInDB, wantSkippedIndexReport bool) {
	t.Helper()

	ddlResp, err := databaseAdmin.GetDatabaseDdl(ctx, &databasepb.GetDatabaseDdlRequest{Database: dbURI})
	if err != nil {
		t.Fatalf("failed to read Spanner database DDL: %v", err)
	}
	liveDDL := strings.ToLower(strings.Join(ddlResp.Statements, "\n"))

	for _, want := range []string{
		"fk_child_parent_num",
		"fk_child_parent_int",
		"fk_m_num_p_int",
		"fk_g_int_m_num",
		"fk_c_len_p_len",
		"ix_child_pid",
		"create unique index",
		"u_num_code_key",
	} {
		assert.Contains(t, liveDDL, want, "expected %q in live Spanner DDL:\n%s", want, liveDDL)
	}
	if wantPricesIndexInDB {
		assert.Contains(t, liveDDL, "ix_prices_amt", "expected ix_prices_amt in live Spanner DDL:\n%s", liveDDL)
	} else {
		assert.NotContains(t, liveDDL, "ix_prices_amt", "expected ix_prices_amt to be skipped in Spanner PG DDL:\n%s", liveDDL)
	}

	reportBytes, err := os.ReadFile(fmt.Sprintf("%s.report.txt", filePrefix))
	if err != nil {
		t.Fatalf("failed to read report file: %v", err)
	}
	report := strings.ReplaceAll(string(reportBytes), "\n   ", " ")
	assert.Contains(t, strings.ToLower(report), "no unexpected conditions", "report had unexpected conditions:\n%s", report)
	assert.Contains(t, report, "Column type was changed to match the referenced foreign key column", "expected FK alignment warning in report:\n%s", report)
	if wantSkippedIndexReport {
		assert.Contains(t, report, "Index 'ix_prices_amt' on column(s) 'amount' was skipped because Spanner PostgreSQL does not support indexes on NUMERIC columns", "expected skipped PG NUMERIC index warning in report:\n%s", report)
	} else {
		assert.NotContains(t, report, "does not support indexes on NUMERIC columns", "unexpected PG NUMERIC index skip warning in GoogleSQL report:\n%s", report)
	}

	client, err := spanner.NewClient(ctx, dbURI)
	if err != nil {
		t.Fatalf("failed to create spanner client: %v", err)
	}
	defer client.Close()

	for table, wantCount := range map[string]int64{
		"parent_num": 2,
		"child_num":  2,
		"u_num":      2,
		"prices":     1,
	} {
		iter := client.Single().Query(ctx, spanner.Statement{SQL: fmt.Sprintf("SELECT COUNT(*) FROM %s", table)})
		row, err := iter.Next()
		iter.Stop()
		if err != nil {
			t.Fatalf("failed to count rows in %s: %v", table, err)
		}
		var got int64
		if err := row.Column(0, &got); err != nil {
			t.Fatalf("failed to parse row count for %s: %v", table, err)
		}
		assert.Equal(t, wantCount, got, "row count mismatch for %s", table)
	}

	iter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT mid_id FROM g_int WHERE id = 1"})
	row, err := iter.Next()
	iter.Stop()
	if err != nil {
		t.Fatalf("failed to query g_int: %v", err)
	}
	var midID int64
	if err := row.Column(0, &midID); err != nil {
		t.Fatalf("failed to parse g_int.mid_id as INT64: %v", err)
	}
	assert.Equal(t, int64(10), midID)

	iter2 := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT code FROM c_len WHERE id = 1"})
	row2, err := iter2.Next()
	iter2.Stop()
	if err != nil {
		t.Fatalf("failed to query c_len: %v", err)
	}
	var code string
	if err := row2.Column(0, &code); err != nil {
		t.Fatalf("failed to parse c_len.code: %v", err)
	}
	assert.Equal(t, "abc", code)
}
