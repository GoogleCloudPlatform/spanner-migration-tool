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

// Package web defines web APIs to be used with Spanner migration tool frontend.
// Apart from schema conversion, this package involves API to update
// converted schema.
package webv2

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"io"
	"io/ioutil"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	instance "cloud.google.com/go/spanner/admin/instance/apiv1"
	cassandraaccessor "github.com/GoogleCloudPlatform/spanner-migration-tool/accessors/cassandra"
	cc "github.com/GoogleCloudPlatform/spanner-migration-tool/accessors/clients/cassandra"
	storageclient "github.com/GoogleCloudPlatform/spanner-migration-tool/accessors/clients/storage"
	storageaccessor "github.com/GoogleCloudPlatform/spanner-migration-tool/accessors/storage"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/cmd"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/utils"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/conversion"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal/reports"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/logger"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/profiles"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/proto/migration"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/config"
	helpers "github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/helpers"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/types"
	utilities "github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/utilities"
	"github.com/pkg/browser"
	instancepb "google.golang.org/genproto/googleapis/spanner/admin/instance/v1"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/session"

	_ "github.com/go-sql-driver/mysql"
	"github.com/gorilla/handlers"

	index "github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/index"
	primarykey "github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/primarykey"

)

func createDatabaseConnectionString(config types.DriverConfig) (string, error) {

	var dataSourceName string
	switch config.Driver {
	case constants.MYSQL:
		cfg := mysql.NewConfig()
		cfg.User = config.User
		cfg.Passwd = config.Password
		cfg.Net = "tcp"
		cfg.Addr = fmt.Sprintf("%s:%s", config.Host, config.Port)
		cfg.DBName = config.Database
		dataSourceName = cfg.FormatDSN()
	case constants.POSTGRES:
		u := url.URL{
			Scheme:   config.Driver,
			User:     url.UserPassword(config.User, config.Password),
			Host:     fmt.Sprintf("%s:%s", config.Host, config.Port),
			Path:     config.Database,
			RawQuery: "sslmode=disable", // Add other parameters here
		}
		dataSourceName = u.String()
	case constants.SQLSERVER:
		u := url.URL{
			Scheme: "sqlserver",
			User:   url.UserPassword(config.User, config.Password),
			Host:   fmt.Sprintf("%s:%s", config.Host, config.Port),
		}
		q := u.Query()
		q.Set("database", config.Database)
		u.RawQuery = q.Encode()
		dataSourceName = u.String()
	case constants.ORACLE:
		dataSourceName = profiles.GetORACLEConnectionStr(config.Host, config.Port, config.User, config.Password, config.Database)
	default:
		return "", fmt.Errorf("driver : '%s' is not supported", config.Driver)
	}
	return dataSourceName, nil
}

// TODO:(searce):
// 1) Test cases for APIs
// 2) API for saving/updating table-level changes.
// 3) API for showing logs
// 4) Split all routing to an route.go file
// 5) API for downloading the schema file, ddl file and summary report file.
// 6) Update schema conv after setting global datatypes and return conv. (setTypeMap)
// 7) Add rateConversion() in schema conversion, ddl and report APIs.
// 8) Add an overview in summary report API

// databaseConnection creates connection with database
func databaseConnection(w http.ResponseWriter, r *http.Request) {
	reqBody, err := ioutil.ReadAll(r.Body)
	if err != nil {
		http.Error(w, fmt.Sprintf("Body Read Error : %v", err), http.StatusInternalServerError)
		return
	}
	var config types.DriverConfig
	err = json.Unmarshal(reqBody, &config)
	if err != nil {
		http.Error(w, fmt.Sprintf("Request Body parse error : %v", err), http.StatusBadRequest)
		return
	}
	var dataSourceName string
	switch config.Driver {
	case constants.CASSANDRA:
		if config.IsSharded {
			http.Error(w, "sharded migrations are currently only supported for MySQL, Oracle, and SQL Server databases", http.StatusBadRequest)
			return
		}
		// Cassandra does not use sql.Open. We use the accessor to validate the connection.
		keyspaceMetadata, err := validateCassandraConnection(config)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		sessionState := session.GetSessionState()
		sessionState.SourceDB = nil
		sessionState.DbName = config.Database
		sessionState.Driver = config.Driver
		sessionState.KeyspaceMetadata = keyspaceMetadata
		sessionState.SessionFile = ""
		sessionState.Dialect = config.Dialect
		sessionState.IsSharded = false
		sessionState.SourceDBConnDetails = session.SourceDBConnDetails{
			Host:           config.Host,
			Port:           config.Port,
			User:           config.User,
			Password:       config.Password,
			Database:       config.Database,
			DataCenter:     config.DataCenter,
			ConnectionType: helpers.DIRECT_CONNECT_MODE,
		}
		w.WriteHeader(http.StatusOK)
		return
	default:
		if config.IsSharded && config.Driver != constants.MYSQL && config.Driver != constants.ORACLE && config.Driver != constants.SQLSERVER {
			http.Error(w, "sharded migrations are currently only supported for MySQL, Oracle, and SQL Server databases", http.StatusBadRequest)
			return
		}
		dataSourceName, err = createDatabaseConnectionString(config)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	sourceDB, err := sql.Open(config.Driver, dataSourceName)
	if err != nil {
		http.Error(w, fmt.Sprintf("Database connection error, check connection properties, ERROR: %v", profiles.SanitizeConnectionError(err)), http.StatusInternalServerError)
		return
	}
	// Open doesn't open a connection. Validate database connection.
	err = sourceDB.Ping()
	if err != nil {
		http.Error(w, fmt.Sprintf("Database connection error, check connection properties, ERROR: %v", profiles.SanitizeConnectionError(err)), http.StatusInternalServerError)
		return
	}

	sessionState := session.GetSessionState()
	sessionState.SourceDB = sourceDB
	sessionState.DbName = config.Database
	// schema and user is same in oracle.
	if config.Driver == constants.ORACLE {
		sessionState.DbName = config.User
	}
	sessionState.Driver = config.Driver
	sessionState.SessionFile = ""
	sessionState.Dialect = config.Dialect
	sessionState.IsSharded = config.IsSharded
	sessionState.SourceDBConnDetails = session.SourceDBConnDetails{
		Host:           config.Host,
		Port:           config.Port,
		User:           config.User,
		Password:       config.Password,
		Database:       config.Database,
		ConnectionType: helpers.DIRECT_CONNECT_MODE,
	}
	w.WriteHeader(http.StatusOK)
}

func setSourceDBDetailsForDump(w http.ResponseWriter, r *http.Request) {
	sessionState := session.GetSessionState()
	reqBody, err := ioutil.ReadAll(r.Body)
	if err != nil {
		http.Error(w, fmt.Sprintf("Body Read Error : %v", err), http.StatusInternalServerError)
		return
	}
	var dc types.DumpConfig
	err = json.Unmarshal(reqBody, &dc)
	if err != nil {
		http.Error(w, fmt.Sprintf("Request Body parse error : %v", err), http.StatusBadRequest)
		return
	}
	f, err := helpers.OpenUploadFile(dc.FilePath)
	if err != nil {
		if errors.Is(err, helpers.ErrInvalidUploadPath) {
			http.Error(w, "Invalid dump file path", http.StatusBadRequest)
			return
		}
		http.Error(w, fmt.Sprintf("Failed to open dump file : %v, no such file or directory", filepath.Join(constants.UPLOAD_FILE_DIR, dc.FilePath)), http.StatusNotFound)
		return
	}
	f.Close()
	sessionState.SourceDBConnDetails = session.SourceDBConnDetails{
		Path:           filepath.Join(constants.UPLOAD_FILE_DIR, dc.FilePath),
		ConnectionType: helpers.DUMP_MODE,
	}
	w.WriteHeader(http.StatusOK)
}

// getSourceProfileConfig returns the configured source profile by the user
func getSourceProfileConfig(w http.ResponseWriter, r *http.Request) {
	sessionState := session.GetSessionState()
	sourceProfileConfig := sessionState.SourceProfileConfig

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(sourceProfileConfig)
}



func setShardsSourceDBDetailsForBulk(w http.ResponseWriter, r *http.Request) {
	sessionState := session.GetSessionState()
	reqBody, err := ioutil.ReadAll(r.Body)
	if err != nil {
		http.Error(w, fmt.Sprintf("Body Read Error : %v", err), http.StatusInternalServerError)
		return
	}
	var shardConfigs types.DriverConfigs
	err = json.Unmarshal(reqBody, &shardConfigs)
	if err != nil {
		http.Error(w, fmt.Sprintf("Request Body parse error : %v", err), http.StatusBadRequest)
		return
	}
	var connDetailsList []profiles.DirectConnectionConfig
	for i, config := range shardConfigs.DbConfigs {
		driver := config.Driver
		if driver == "" {
			driver = sessionState.Driver
		}
		if driver != constants.MYSQL {
			http.Error(w, "sharded data migration is currently only supported for MySQL databases", http.StatusBadRequest)
			return
		}
		dataSourceName := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s", config.User, config.Password, config.Host, config.Port, config.Database)
		sourceDB, err := sql.Open(driver, dataSourceName)
		if err != nil {
			http.Error(w, "Database connection error, check connection properties.", http.StatusInternalServerError)
			return
		}
		// Open doesn't open a connection. Validate database connection.
		err = sourceDB.Ping()
		if err != nil {
			http.Error(w, "Database connection error, check connection properties.", http.StatusInternalServerError)
			return
		}
		sessionState.DbName = config.Database
		sessionState.SessionFile = ""
		connDetail := profiles.DirectConnectionConfig{
			Host:        config.Host,
			Port:        config.Port,
			User:        config.User,
			Password:    config.Password,
			DbName:      config.Database,
			DataShardId: config.DataShardId,
		}
		connDetailsList = append(connDetailsList, connDetail)
		//set the first shard as the schema shard when restoring from a session file
		if shardConfigs.IsRestoredSession == constants.SESSION_FILE {
			if i == 0 {
				sessionState.SourceDBConnDetails = session.SourceDBConnDetails{
					Host:           config.Host,
					Port:           config.Port,
					User:           config.User,
					Password:       config.Password,
					Database:       config.Database,
					ConnectionType: helpers.DIRECT_CONNECT_MODE,
				}
			}
		}
	}
	sessionState.ShardedDbConnDetails = connDetailsList
	w.WriteHeader(http.StatusOK)
}

func setSourceDBDetailsForDirectConnect(w http.ResponseWriter, r *http.Request) {
	sessionState := session.GetSessionState()
	reqBody, err := ioutil.ReadAll(r.Body)
	if err != nil {
		http.Error(w, fmt.Sprintf("Body Read Error : %v", err), http.StatusInternalServerError)
		return
	}
	var config types.DriverConfig
	err = json.Unmarshal(reqBody, &config)
	if err != nil {
		http.Error(w, fmt.Sprintf("Request Body parse error : %v", err), http.StatusBadRequest)
		return
	}

	var dataSourceName string
	switch config.Driver {
	case constants.POSTGRES:
		dataSourceName = fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable", config.Host, config.Port, config.User, config.Password, config.Database)
	case constants.MYSQL:
		dataSourceName = fmt.Sprintf("%s:%s@tcp(%s:%s)/%s", config.User, config.Password, config.Host, config.Port, config.Database)
	case constants.SQLSERVER:
		u := url.URL{
			Scheme: "sqlserver",
			User:   url.UserPassword(config.User, config.Password),
			Host:   fmt.Sprintf("%s:%s", config.Host, config.Port),
		}
		q := u.Query()
		q.Set("database", config.Database)
		u.RawQuery = q.Encode()
		dataSourceName = u.String()
	case constants.ORACLE:
		dataSourceName = profiles.GetORACLEConnectionStr(config.Host, config.Port, config.User, config.Password, config.Database)
	case constants.CASSANDRA:
		keyspaceMetadata, err := validateCassandraConnection(config)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		sessionState.DbName = config.Database
		sessionState.KeyspaceMetadata = keyspaceMetadata
		sessionState.SessionFile = ""
		sessionState.SourceDBConnDetails = session.SourceDBConnDetails{
			Host:           config.Host,
			Port:           config.Port,
			User:           config.User,
			Password:       config.Password,
			Database:       config.Database,
			DataCenter:     config.DataCenter,
			ConnectionType: helpers.DIRECT_CONNECT_MODE,
		}
		w.WriteHeader(http.StatusOK)
		return
	default:
		http.Error(w, fmt.Sprintf("Driver : '%s' is not supported", config.Driver), http.StatusBadRequest)
		return
	}
	sourceDB, err := sql.Open(config.Driver, dataSourceName)
	if err != nil {
		http.Error(w, "Database connection error, check connection properties.", http.StatusInternalServerError)
		return
	}
	// Open doesn't open a connection. Validate database connection.
	err = sourceDB.Ping()
	if err != nil {
		http.Error(w, "Database connection error, check connection properties.", http.StatusInternalServerError)
		return
	}

	sessionState.DbName = config.Database
	// schema and user is same in oracle.
	if config.Driver == constants.ORACLE {
		sessionState.DbName = config.User
	}
	sessionState.SessionFile = ""
	sessionState.SourceDBConnDetails = session.SourceDBConnDetails{
		Host:           config.Host,
		Port:           config.Port,
		User:           config.User,
		Password:       config.Password,
		Database:       config.Database,
		ConnectionType: helpers.DIRECT_CONNECT_MODE,
	}
	w.WriteHeader(http.StatusOK)
}

func validateCassandraConnection(config types.DriverConfig) (cc.KeyspaceMetadataInterface, error) {
	sourceProfile := profiles.SourceProfile{
		Driver: constants.CASSANDRA,
		Conn: profiles.SourceProfileConnection{
			Ty: profiles.SourceProfileConnectionTypeCassandra,
			Cassandra: profiles.SourceProfileConnectionCassandra{
				Host:       config.Host,
				Port:       config.Port,
				Keyspace:   config.Database,
				DataCenter: config.DataCenter,
				User:       config.User,
				Pwd:        config.Password,
			},
		},
	}

	accessor, keyspaceMetadata, err := cassandraaccessor.NewCassandraAccessor(sourceProfile)
	if err != nil {
		return nil, fmt.Errorf("Cassandra connection error: %w", err)
	}
	accessor.Close()
	return keyspaceMetadata, nil
}

// loadSession load seesion file to Spanner migration tool.
func loadSession(w http.ResponseWriter, r *http.Request) {
	sessionState := session.GetSessionState()

	utilities.InitObjectId()

	reqBody, err := ioutil.ReadAll(r.Body)
	if err != nil {
		http.Error(w, fmt.Sprintf("Body Read Error : %v", err), http.StatusInternalServerError)
		return
	}
	var s session.SessionParams
	err = json.Unmarshal(reqBody, &s)
	if err != nil {
		http.Error(w, fmt.Sprintf("Request Body parse error : %v", err), http.StatusBadRequest)
		return
	}
	f, err := helpers.OpenUploadFile(s.FilePath)
	if err != nil {
		if errors.Is(err, helpers.ErrInvalidUploadPath) {
			http.Error(w, "Invalid session file path", http.StatusBadRequest)
			return
		}
		http.Error(w, fmt.Sprintf("Failed to open session file : %v, no such file or directory", s.FilePath), http.StatusNotFound)
		return
	}
	sessionBytes, err := io.ReadAll(f)
	f.Close()
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to read session file : %v", err), http.StatusInternalServerError)
		return
	}

	conv := internal.MakeConv()
	metadata := session.SessionMetadata{}

	if err := json.Unmarshal(sessionBytes, &metadata); err != nil {
		http.Error(w, fmt.Sprintf("Failed to parse session file : %v", err), http.StatusBadRequest)
		return
	}

	dbType := metadata.DatabaseType
	switch dbType {
	case constants.PGDUMP:
		dbType = constants.POSTGRES
	case constants.MYSQLDUMP:
		dbType = constants.MYSQL
	}
	if dbType != s.Driver {
		http.Error(w, fmt.Sprintf("Not a valid %v session file", dbType), http.StatusBadRequest)
		return
	}

	if err := json.Unmarshal(sessionBytes, &conv); err != nil {
		http.Error(w, fmt.Sprintf("Failed to parse session file : %v", err), http.StatusBadRequest)
		return
	}

	sessionMetadata := session.SessionMetadata{
		SessionName:  "NewSession",
		DatabaseType: s.Driver,
		DatabaseName: metadata.DatabaseName,
		Dialect:      conv.SpDialect,
	}

	if sessionMetadata.DatabaseName == "" {
		sessionMetadata.DatabaseName = strings.TrimRight(s.FilePath, filepath.Ext(s.FilePath))
	}

	sessionState.Conv.ConvLock.Lock()
	defer sessionState.Conv.ConvLock.Unlock()

	sessionState.Conv = conv

	primarykey.DetectHotspot()
	index.IndexSuggestion()

	sessionState.Conv.UsedNames = internal.ComputeUsedNames(sessionState.Conv)

	sessionFilePath := filepath.Join(constants.UPLOAD_FILE_DIR, s.FilePath)
	sessionState.SessionMetadata = sessionMetadata
	sessionState.Driver = s.Driver
	sessionState.SessionFile = sessionFilePath
	sessionState.SourceDBConnDetails = session.SourceDBConnDetails{
		Path:           sessionFilePath,
		ConnectionType: helpers.SESSION_FILE_MODE,
	}
	sessionState.Dialect = conv.SpDialect
	sessionState.IsSharded = conv.IsSharded

	convm := session.ConvWithMetadata{
		SessionMetadata: sessionMetadata,
		Conv:            conv,
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(convm)
}

func fetchLastLoadedSessionDetails(w http.ResponseWriter, r *http.Request) {
	sessionState := session.GetSessionState()
	convm := session.ConvWithMetadata{
		SessionMetadata: sessionState.SessionMetadata,
		Conv:            sessionState.Conv,
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(convm)
}

// getSchemaFile generates schema file and returns file path.
func getSchemaFile(w http.ResponseWriter, r *http.Request) {
	ioHelper := &utils.IOStreams{In: os.Stdin, Out: os.Stdout}
	var err error
	now := time.Now()
	filePrefix, err := utilities.GetFilePrefix(now)
	if err != nil {
		http.Error(w, fmt.Sprintf("Can not get file prefix : %v", err), http.StatusInternalServerError)
	}
	schemaFileName := "frontend/" + filePrefix + "schema.txt"

	sessionState := session.GetSessionState()
	sessionState.Conv.ConvLock.RLock()
	defer sessionState.Conv.ConvLock.RUnlock()
	conversion.WriteSchemaFile(sessionState.Conv, now, schemaFileName, ioHelper.Out, sessionState.Driver)
	schemaAbsPath, err := filepath.Abs(schemaFileName)
	if err != nil {
		http.Error(w, fmt.Sprintf("Can not create absolute path : %v", err), http.StatusInternalServerError)
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(schemaAbsPath))
}

// getIssueDescription maps IssueDB's Category to corresponding CategoryDescription(if present),
// or to the Brief if not present and pass the map to frontend to be used in assessment report UI
func getIssueDescription(w http.ResponseWriter, r *http.Request) {
	var issuesMap = make(map[string]string)
	for _, issue := range reports.IssueDB {
		if issue.CategoryDescription == "" {
			issuesMap[issue.Category] = issue.Brief
		} else {
			issuesMap[issue.Category] = issue.CategoryDescription
		}
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(issuesMap)
}

func getBackendHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// ToDo : To Remove once Rules Component updated
// addIndexes checks the new names for spanner name validity, ensures the new names are already not used by existing tables
// secondary indexes or foreign key constraints. If above checks passed then new indexes are added to the schema else appropriate
// error thrown.
func getSourceDestinationSummary(w http.ResponseWriter, r *http.Request) {
	sessionState := session.GetSessionState()
	sessionState.Conv.ConvLock.RLock()
	defer sessionState.Conv.ConvLock.RUnlock()
	// GetSourceDestinationSummary is called when the user enters prepare migration page
	// Getting and populating SpannerProjectId if it doesn't exist.
	if sessionState.SpannerProjectId == "" {
		sessionState.SpannerProjectId = sessionState.GCPProjectID
	}
	var sessionSummary types.SessionSummary
	databaseType, err := helpers.GetSourceDatabaseFromDriver(sessionState.Driver)
	if err != nil {
		http.Error(w, fmt.Sprintf("Error while getting source database: %v", err), http.StatusBadRequest)
		return
	}
	sessionSummary.DatabaseType = databaseType
	sessionSummary.SourceDatabaseName = sessionState.DbName
	sessionSummary.ConnectionType = sessionState.SourceDBConnDetails.ConnectionType
	sessionSummary.SourceTableCount = len(sessionState.Conv.SrcSchema)
	sessionSummary.SpannerTableCount = len(sessionState.Conv.SpSchema)

	sourceIndexCount, spannerIndexCount := 0, 0
	for _, spannerSchema := range sessionState.Conv.SpSchema {
		spannerIndexCount = spannerIndexCount + len(spannerSchema.Indexes)
	}
	for _, sourceSchema := range sessionState.Conv.SrcSchema {
		sourceIndexCount = sourceIndexCount + len(sourceSchema.Indexes)
	}
	sessionSummary.SourceIndexCount = sourceIndexCount
	sessionSummary.SpannerIndexCount = spannerIndexCount
	ctx := context.Background()
	instanceClient, err := instance.NewInstanceAdminClient(ctx)
	if err != nil {
		log.Println("instance admin client creation error")
		http.Error(w, fmt.Sprintf("Error while creating instance admin client : %v", err), http.StatusBadRequest)
		return
	}
	instanceInfo, err := instanceClient.GetInstance(ctx, &instancepb.GetInstanceRequest{Name: fmt.Sprintf("projects/%s/instances/%s", sessionState.SpannerProjectId, sessionState.SpannerInstanceID)})
	if err != nil {
		log.Println("get instance error")
		http.Error(w, fmt.Sprintf("Error while getting instance information : %v", err), http.StatusBadRequest)
		return
	}
	instanceConfig, err := instanceClient.GetInstanceConfig(ctx, &instancepb.GetInstanceConfigRequest{Name: instanceInfo.Config})
	if err != nil {
		log.Println("get instance config error")
		http.Error(w, fmt.Sprintf("Error while getting instance config : %v", err), http.StatusBadRequest)
		return
	}
	for _, replica := range instanceConfig.Replicas {
		if replica.DefaultLeaderLocation {
			sessionSummary.Region = replica.Location
		}
	}
	sessionState.Region = sessionSummary.Region
	sessionSummary.NodeCount = int(instanceInfo.NodeCount)
	sessionSummary.ProcessingUnits = int(instanceInfo.ProcessingUnits)
	sessionSummary.Instance = sessionState.SpannerInstanceID
	sessionSummary.Dialect = helpers.GetDialectDisplayStringFromDialect(sessionState.Dialect)
	sessionSummary.IsSharded = sessionState.Conv.IsSharded
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(sessionSummary)
}

func updateProgress(w http.ResponseWriter, r *http.Request) {

	var detail types.ProgressDetails
	sessionState := session.GetSessionState()
	sessionState.Conv.ConvLock.RLock()
	defer sessionState.Conv.ConvLock.RUnlock()
	if sessionState.Error != nil {
		detail.ErrorMessage = sessionState.Error.Error()
	} else {
		detail.ErrorMessage = ""
		detail.Progress, detail.ProgressStatus = sessionState.Conv.Audit.Progress.ReportProgress()
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(detail)
}

func migrate(w http.ResponseWriter, r *http.Request) {

	log.Println("request started", "method", r.Method, "path", r.URL.Path)
	reqBody, err := ioutil.ReadAll(r.Body)
	if err != nil {
		log.Println("request's body Read Error")
		http.Error(w, fmt.Sprintf("Body Read Error : %v", err), http.StatusInternalServerError)
	}

	details := types.MigrationDetails{}
	err = json.Unmarshal(reqBody, &details)
	if err != nil {
		log.Println("request's Body parse error")
		http.Error(w, fmt.Sprintf("Request Body parse error : %v", err), http.StatusBadRequest)
		return
	}
	sessionState := session.GetSessionState()
	if (details.IsSharded || sessionState.IsSharded) &&
		sessionState.Driver != constants.MYSQL &&
		details.MigrationMode != helpers.SCHEMA_ONLY {
		http.Error(w, "sharded data migration is currently only supported for MySQL databases; please use Schema mode for Oracle and SQL Server", http.StatusBadRequest)
		return
	}
	sessionState.Error = nil
	ctx := context.Background()
	sessionState.Conv.Audit.Progress = internal.Progress{}
	sessionState.Conv.UI = true
	sourceProfile, targetProfile, ioHelper, dbName, err := getSourceAndTargetProfiles(ctx, sessionState, details)
	// TODO: Fix UX flow of migration project id
	migrationProjectId := sessionState.GCPProjectID
	if sessionState.SpannerProjectId == "" {
		sessionState.SpannerProjectId = sessionState.GCPProjectID
	}
	if err != nil {
		log.Println("can't get source and target profile")
		http.Error(w, fmt.Sprintf("Can't get source and target profiles: %v", err), http.StatusBadRequest)
		return
	}
	err = writeSessionFile(ctx, sessionState)
	if err != nil {
		log.Println("can't write session file")
		http.Error(w, fmt.Sprintf("Can't write session file to GCS: %v", err), http.StatusBadRequest)
		return
	}
	sessionState.Conv.ResetStats()
	sessionState.Conv.Audit.Progress = internal.Progress{}
	// Set env variable SKIP_METRICS_POPULATION to true in case of dev testing
	sessionState.Conv.Audit.SkipMetricsPopulation = os.Getenv("SKIP_METRICS_POPULATION") == "true"
	if details.MigrationMode == helpers.SCHEMA_ONLY {
		log.Println("Starting schema only migration")
		sessionState.Conv.Audit.MigrationType = migration.MigrationData_SCHEMA_ONLY.Enum()
		go cmd.MigrateDatabase(ctx, migrationProjectId, targetProfile, sourceProfile, dbName, &ioHelper, &cmd.SchemaCmd{}, sessionState.Conv, &sessionState.Error)
	} else if details.MigrationMode == helpers.DATA_ONLY {
		dataCmd := &cmd.DataCmd{
			SkipForeignKeys: details.SkipForeignKeys,
			WriteLimit:      cmd.DefaultWritersLimit,
		}
		log.Println("Starting data only migration")
		sessionState.Conv.Audit.MigrationType = migration.MigrationData_DATA_ONLY.Enum()
		go cmd.MigrateDatabase(ctx, migrationProjectId, targetProfile, sourceProfile, dbName, &ioHelper, dataCmd, sessionState.Conv, &sessionState.Error)
	} else {
		schemaAndDataCmd := &cmd.SchemaAndDataCmd{
			SkipForeignKeys: details.SkipForeignKeys,
			WriteLimit:      cmd.DefaultWritersLimit,
		}
		log.Println("Starting schema and data migration")
		sessionState.Conv.Audit.MigrationType = migration.MigrationData_SCHEMA_AND_DATA.Enum()
		go cmd.MigrateDatabase(ctx, migrationProjectId, targetProfile, sourceProfile, dbName, &ioHelper, schemaAndDataCmd, sessionState.Conv, &sessionState.Error)
	}
	w.WriteHeader(http.StatusOK)
	log.Println("migration completed", "method", r.Method, "path", r.URL.Path, "remoteaddr", r.RemoteAddr)
}

func getGeneratedResources(w http.ResponseWriter, r *http.Request) {
	var generatedResources types.GeneratedResources
	sessionState := session.GetSessionState()
	sessionState.Conv.ConvLock.RLock()
	defer sessionState.Conv.ConvLock.RUnlock()
	generatedResources.MigrationJobId = sessionState.Conv.Audit.MigrationRequestId
	generatedResources.DatabaseName = sessionState.SpannerDatabaseName
	generatedResources.DatabaseUrl = fmt.Sprintf("https://console.cloud.google.com/spanner/instances/%v/databases/%v/details/tables?project=%v", sessionState.SpannerInstanceID, sessionState.SpannerDatabaseName, sessionState.SpannerProjectId)
	generatedResources.BucketName = sessionState.Bucket + sessionState.RootPath
	generatedResources.BucketUrl = fmt.Sprintf("https://console.cloud.google.com/storage/browser/%v", sessionState.Bucket+sessionState.RootPath)
	generatedResources.ShardToShardResourcesMap = map[string][]types.ResourceDetails{}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(generatedResources)
}

func getSourceAndTargetProfiles(ctx context.Context, sessionState *session.SessionState, details types.MigrationDetails) (profiles.SourceProfile, profiles.TargetProfile, utils.IOStreams, string, error) {
	var (
		sourceProfileString string
		err                 error
	)
	sourceDBConnectionDetails := sessionState.SourceDBConnDetails
	if sourceDBConnectionDetails.ConnectionType == helpers.DUMP_MODE {
		sourceProfileString = fmt.Sprintf("file=%v,format=dump", sourceDBConnectionDetails.Path)
	} else if details.IsSharded {
		sourceProfileString, err = getSourceProfileStringForShardedMigrations(sessionState, details)
		if err != nil {
			return profiles.SourceProfile{}, profiles.TargetProfile{}, utils.IOStreams{}, "", fmt.Errorf("error while creating config to initiate sharded migration:%v", err)
		}
	} else if sessionState.Driver == constants.CASSANDRA {
		sourceProfileString = fmt.Sprintf("\"host=%v\",\"port=%v\",\"user=%v\",\"password=%v\",\"keyspace=%v\",\"datacenter=%v\"",
			sourceDBConnectionDetails.Host,
			sourceDBConnectionDetails.Port,
			sourceDBConnectionDetails.User,
			sourceDBConnectionDetails.Password,
			sessionState.DbName,
			sourceDBConnectionDetails.DataCenter)
	} else {
		sourceProfileString = buildDirectConnectSourceProfileString(sourceDBConnectionDetails, sessionState.DbName)
	}

	sessionState.SpannerDatabaseName = details.TargetDetails.TargetDB
	targetProfileString := fmt.Sprintf("project=%v,instance=%v,dbName=%v,dialect=%v", sessionState.SpannerProjectId, sessionState.SpannerInstanceID, details.TargetDetails.TargetDB, sessionState.Dialect)
	if details.TargetDetails.DefaultTimezone != "" {
		targetProfileString = fmt.Sprintf("%v,defaultTimezone=%v", targetProfileString, details.TargetDetails.DefaultTimezone)
	}
		sessionState.Conv.Audit.MigrationRequestId, _ = utils.GenerateName("smt-job")
		sessionState.Conv.Audit.MigrationRequestId = strings.Replace(sessionState.Conv.Audit.MigrationRequestId, "_", "-", -1)
		if details.TargetDetails.GcsMetadataPath.GcsBucketName != "" {
			if details.TargetDetails.GcsMetadataPath.GcsBucketRootPath == "" {
				sessionState.Bucket = details.TargetDetails.GcsMetadataPath.GcsBucketName
				if !strings.HasSuffix(sessionState.Bucket, "/") {
					sessionState.RootPath = "/"
				} else {
					sessionState.RootPath = ""
				}
			} else {
				sessionState.Bucket = details.TargetDetails.GcsMetadataPath.GcsBucketName
				if !strings.HasSuffix(sessionState.Bucket, "/") {
					sessionState.Bucket = sessionState.Bucket + "/"
				}
				sessionState.RootPath = details.TargetDetails.GcsMetadataPath.GcsBucketRootPath
				if !strings.HasSuffix(sessionState.RootPath, "/") {
					sessionState.RootPath = sessionState.RootPath + "/"
				}
			}
		} else {
			sessionState.Bucket = strings.ToLower(sessionState.Conv.Audit.MigrationRequestId)
			sessionState.RootPath = "/"
		}
	source, err := helpers.GetSourceDatabaseFromDriver(sessionState.Driver)
	if err != nil {
		return profiles.SourceProfile{}, profiles.TargetProfile{}, utils.IOStreams{}, "", fmt.Errorf("error while getting source database: %v", err)
	}
	sourceProfile, targetProfile, ioHelper, dbName, err := cmd.PrepareMigrationPrerequisites(sourceProfileString, targetProfileString, source, false)
	if err != nil && sourceDBConnectionDetails.ConnectionType != helpers.SESSION_FILE_MODE {
		return profiles.SourceProfile{}, profiles.TargetProfile{}, utils.IOStreams{}, "", fmt.Errorf("error while preparing prerequisites for migration: %v", err)
	}
	sourceProfile.Driver = sessionState.Driver

	return sourceProfile, targetProfile, ioHelper, dbName, nil
}

func getSourceProfileStringForShardedMigrations(sessionState *session.SessionState, details types.MigrationDetails) (string, error) {
	fileName := sessionState.Conv.Audit.MigrationRequestId + "-sharding.cfg"
	if details.MigrationType != helpers.LOW_DOWNTIME_MIGRATION {
		err := createConfigFileForShardedBulkMigration(sessionState, details, fileName)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("config=%v", fileName), nil
	}
	return "", fmt.Errorf("low downtime migration is no longer supported")

}


func resolveSourceDBName(conn session.SourceDBConnDetails, fallbackDbName string) string {
	if conn.Database != "" {
		return conn.Database
	}
	return fallbackDbName
}

func buildDirectConnectSourceProfileString(conn session.SourceDBConnDetails, fallbackDbName string) string {
	return fmt.Sprintf("\"host=%v\",\"port=%v\",\"user=%v\",\"password=%v\",\"dbName=%v\"",
		conn.Host, conn.Port, conn.User, conn.Password, resolveSourceDBName(conn, fallbackDbName))
}

func createConfigFileForShardedBulkMigration(sessionState *session.SessionState, details types.MigrationDetails, fileName string) error {
	schemaDbName := resolveSourceDBName(sessionState.SourceDBConnDetails, sessionState.DbName)
	sourceProfileConfig := profiles.SourceProfileConfig{
		ConfigType: constants.BULK_MIGRATION,
		ShardConfigurationBulk: profiles.ShardConfigurationBulk{
			SchemaSource: profiles.DirectConnectionConfig{
				Host:     sessionState.SourceDBConnDetails.Host,
				User:     sessionState.SourceDBConnDetails.User,
				Password: sessionState.SourceDBConnDetails.Password,
				Port:     sessionState.SourceDBConnDetails.Port,
				DbName:   schemaDbName,
			},
			DataShards: sessionState.ShardedDbConnDetails,
		},
	}
	file, err := json.MarshalIndent(sourceProfileConfig, "", " ")
	if err != nil {
		return fmt.Errorf("error while marshalling json: %v", err)
	}

	err = ioutil.WriteFile(fileName, file, 0644)
	if err != nil {
		return fmt.Errorf("error while writing json to file: %v", err)
	}
	return nil
}

func writeSessionFile(ctx context.Context, sessionState *session.SessionState) error {
	sc, err := storageclient.NewStorageClientImpl(ctx)
	if err != nil {
		return err
	}
	sa := storageaccessor.StorageAccessorImpl{}
	err = sa.CreateGCSBucket(ctx, sc, storageaccessor.StorageBucketMetadata{
		BucketName:    sessionState.Bucket,
		ProjectID:     sessionState.GCPProjectID,
		Location:      sessionState.Region,
		Ttl:           0,
		MatchesPrefix: nil,
	})
	if err != nil {
		return fmt.Errorf("error while creating bucket: %v", err)
	}

	convJSON, err := json.MarshalIndent(sessionState.Conv, "", " ")
	if err != nil {
		return fmt.Errorf("can't encode session state to JSON: %v", err)
	}
	err = sa.WriteDataToGCS(ctx, sc, "gs://"+sessionState.Bucket+sessionState.RootPath, "session.json", string(convJSON))
	if err != nil {
		return fmt.Errorf("error while writing to GCS: %v", err)
	}
	return nil
}


func uploadFile(w http.ResponseWriter, r *http.Request) {

	r.ParseMultipartForm(10 << 20)
	// FormFile returns the first file for the given key `myFile`
	// it also returns the FileHeader so we can get the Filename,
	// the Header and the size of the file
	file, handlers, err := r.FormFile("myFile")
	if err != nil {
		http.Error(w, fmt.Sprintf("error retrieving the file"), http.StatusBadRequest)
		return
	}
	defer file.Close()

	if err := helpers.ValidateUploadFilename(handlers.Filename); err != nil {
		http.Error(w, "invalid file name", http.StatusBadRequest)
		return
	}

	// Remove the existing files
	err = os.RemoveAll(constants.UPLOAD_FILE_DIR)
	if err != nil {
		http.Error(w, fmt.Sprintf("error removing existing files"), http.StatusBadRequest)
		return
	}

	err = os.MkdirAll(constants.UPLOAD_FILE_DIR, os.ModePerm)
	if err != nil {
		http.Error(w, fmt.Sprintf("error while creating directory"), http.StatusBadRequest)
		return
	}

	root, err := os.OpenRoot(constants.UPLOAD_FILE_DIR)
	if err != nil {
		http.Error(w, fmt.Sprintf("not able to open upload directory"), http.StatusBadRequest)
		return
	}
	defer root.Close()

	f, err := root.Create(handlers.Filename)
	if err != nil {
		http.Error(w, fmt.Sprintf("not able to create file"), http.StatusBadRequest)
		return
	}
	defer f.Close()

	// read all of the contents of our uploaded file into a byte array
	fileBytes, err := ioutil.ReadAll(file)
	if err != nil {
		http.Error(w, fmt.Sprintf("error reading the file"), http.StatusBadRequest)
		return
	}
	if _, err := f.Write(fileBytes); err != nil {
		http.Error(w, fmt.Sprintf("error writing the file"), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode("file uploaded successfully")
}

// rollback is used to get previous state of conversion in case
// some unexpected error occurs during update operations.
func rollback(err error) error {
	sessionState := session.GetSessionState()

	if sessionState.SessionFile == "" {
		return fmt.Errorf("encountered error %w. rollback failed because we don't have a session file", err)
	}
	sessionState.Conv = internal.MakeConv()
	sessionState.Conv.SpDialect = constants.DIALECT_GOOGLESQL
	err2 := conversion.ReadSessionFile(sessionState.Conv, sessionState.SessionFile)
	if err2 != nil {
		return fmt.Errorf("encountered error %w. rollback failed: %v", err, err2)
	}
	return err
}

func init() {
	sessionState := session.GetSessionState()
	utilities.InitObjectId()
	sessionState.Conv = internal.MakeConv()
	config := config.TryInitializeSpannerConfig()
	session.SetSessionStorageConnectionState(config.GCPProjectID, config.SpannerProjectID, config.SpannerInstanceID)
}

// App connects to the web app v2.
func App(logLevel string, open bool, port int) error {
	err := logger.InitializeLogger(logLevel)
	if err != nil {
		return fmt.Errorf("error initialising webapp, did you specify a valid log-level? [DEBUG, INFO]")
	}
	addr := fmt.Sprintf(":%s", strconv.Itoa(port))
	router := getRoutes()
	logger.Log.Info(fmt.Sprint("Starting Spanner migration tool UI at:", fmt.Sprintf("http://localhost%s", addr)))
	if open {
		browser.OpenURL(fmt.Sprintf("http://localhost%s", addr))
	}
	return http.ListenAndServe(addr, handlers.CORS(handlers.AllowedHeaders([]string{"X-Requested-With", "Content-Type", "Authorization"}), handlers.AllowedMethods([]string{"GET", "POST", "PUT", "HEAD", "OPTIONS"}), handlers.AllowedOrigins([]string{"*"}))(router))
}
