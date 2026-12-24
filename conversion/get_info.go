// Copyright 2024 Google LLC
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

package conversion

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"

	"cloud.google.com/go/cloudsqlconn"
	ca "github.com/GoogleCloudPlatform/spanner-migration-tool/accessors/cassandra"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/utils"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/profiles"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/cassandra"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/mysql"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/oracle"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/postgres"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/sqlserver"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type GetInfoInterface interface {
	getInfoSchemaForShard(migrationProjectId string, shardConnInfo profiles.DirectConnectionConfig, driver string, targetProfile profiles.TargetProfile, sourceProfileDialect profiles.SourceProfileDialectInterface, getInfo GetInfoInterface) (common.InfoSchema, error)
	GetInfoSchemaFromCloudSQL(migrationProjectId string, sourceProfile profiles.SourceProfile, targetProfile profiles.TargetProfile) (common.InfoSchema, error)
	GetInfoSchema(migrationProjectId string, sourceProfile profiles.SourceProfile, targetProfile profiles.TargetProfile) (common.InfoSchema, error)
}
type GetInfoImpl struct{}

func (gi *GetInfoImpl) getInfoSchemaForShard(migrationProjectId string, shardConnInfo profiles.DirectConnectionConfig, driver string, targetProfile profiles.TargetProfile, sourceProfileDialect profiles.SourceProfileDialectInterface, getInfo GetInfoInterface) (common.InfoSchema, error) {
	params := make(map[string]string)
	params["host"] = shardConnInfo.Host
	params["user"] = shardConnInfo.User
	params["dbName"] = shardConnInfo.DbName
	params["port"] = shardConnInfo.Port
	params["password"] = shardConnInfo.Password
	if shardConnInfo.Schema != "" {
		params["schema"] = shardConnInfo.Schema
	}
	getUtilsInfo := utils.GetUtilInfoImpl{}
	var sourceProfileConnection profiles.SourceProfileConnection
	switch driver {
	case constants.MYSQL:
		mysqlConn, err := sourceProfileDialect.NewSourceProfileConnectionMySQL(params, &getUtilsInfo)
		if err != nil {
			return nil, fmt.Errorf("cannot parse connection configuration for shard: %w", err)
		}
		sourceProfileConnection = profiles.SourceProfileConnection{Mysql: mysqlConn, Ty: profiles.SourceProfileConnectionTypeMySQL}
	case constants.SQLSERVER:
		sqlServerConn, err := sourceProfileDialect.NewSourceProfileConnectionSqlServer(params, &getUtilsInfo)
		if err != nil {
			return nil, fmt.Errorf("cannot parse connection configuration for shard: %w", err)
		}
		sourceProfileConnection = profiles.SourceProfileConnection{SqlServer: sqlServerConn, Ty: profiles.SourceProfileConnectionTypeSqlServer}
	case constants.ORACLE:
		oracleConn, err := sourceProfileDialect.NewSourceProfileConnectionOracle(params, &getUtilsInfo)
		if err != nil {
			return nil, fmt.Errorf("cannot parse connection configuration for shard: %w", err)
		}
		sourceProfileConnection = profiles.SourceProfileConnection{Oracle: oracleConn, Ty: profiles.SourceProfileConnectionTypeOracle}
	default:
		return nil, fmt.Errorf("driver %s not supported for sharded migration", driver)
	}
	//create a source profile which contains the sourceProfileConnection object for the shard
	//this is done because GetSQLConnectionStr() should not be aware of sharding
	newSourceProfile := profiles.SourceProfile{Conn: sourceProfileConnection, Ty: profiles.SourceProfileTypeConnection}
	newSourceProfile.Driver = driver
	infoSchema, err := getInfo.GetInfoSchema(migrationProjectId, newSourceProfile, targetProfile)
	if err != nil {
		return nil, err
	}
	return infoSchema, nil
}

func (gi *GetInfoImpl) GetInfoSchemaFromCloudSQL(migrationProjectId string, sourceProfile profiles.SourceProfile, targetProfile profiles.TargetProfile) (common.InfoSchema, error) {
	driver := sourceProfile.Driver
	switch driver {
	case constants.MYSQL:
		var d *cloudsqlconn.Dialer
		var err error
		if sourceProfile.ConnCloudSQL.Mysql.Pwd != "" {
			d, err = cloudsqlconn.NewDialer(context.Background())
		} else {
			d, err = cloudsqlconn.NewDialer(context.Background(), cloudsqlconn.WithIAMAuthN())
		}
		if err != nil {
			return nil, fmt.Errorf("cloudsqlconn.NewDialer: %w", err)
		}
		var opts []cloudsqlconn.DialOption
		instanceName := fmt.Sprintf("%s:%s:%s", sourceProfile.ConnCloudSQL.Mysql.Project, sourceProfile.ConnCloudSQL.Mysql.Region, sourceProfile.ConnCloudSQL.Mysql.InstanceName)
		mysqldriver.RegisterDialContext("cloudsqlconn",
			func(ctx context.Context, addr string) (net.Conn, error) {
				return d.Dial(ctx, instanceName, opts...)
			})

		password := "empty"
		if sourceProfile.ConnCloudSQL.Mysql.Pwd != "" {
			password = sourceProfile.ConnCloudSQL.Mysql.Pwd
		}
		dbURI := fmt.Sprintf("%s:%s@cloudsqlconn(localhost:3306)/%s?parseTime=true",
			sourceProfile.ConnCloudSQL.Mysql.User, password, sourceProfile.ConnCloudSQL.Mysql.Db)

		db, err := sql.Open("mysql", dbURI)
		if err != nil {
			return nil, fmt.Errorf("sql.Open: %w", profiles.SanitizeConnectionError(err))
		}
		if err = db.Ping(); err != nil {
			return nil, fmt.Errorf("failed to connect to source database: %w", profiles.SanitizeConnectionError(err))
		}
		return mysql.InfoSchemaImpl{
			DbName:             sourceProfile.ConnCloudSQL.Mysql.Db,
			Db:                 db,
			MigrationProjectId: migrationProjectId,
			SourceProfile:      sourceProfile,
			TargetProfile:      targetProfile,
		}, nil
	case constants.POSTGRES:
		var d *cloudsqlconn.Dialer
		var err error
		if sourceProfile.ConnCloudSQL.Pg.Pwd != "" {
			d, err = cloudsqlconn.NewDialer(context.Background())
		} else {
			d, err = cloudsqlconn.NewDialer(context.Background(), cloudsqlconn.WithIAMAuthN())
		}
		if err != nil {
			return nil, fmt.Errorf("cloudsqlconn.NewDialer: %w", err)
		}
		var opts []cloudsqlconn.DialOption

		dsn := fmt.Sprintf("user=%s database=%s", sourceProfile.ConnCloudSQL.Pg.User, sourceProfile.ConnCloudSQL.Pg.Db)
		if sourceProfile.ConnCloudSQL.Pg.Pwd != "" {
			dsn = fmt.Sprintf("user=%s password=%s database=%s", sourceProfile.ConnCloudSQL.Pg.User, sourceProfile.ConnCloudSQL.Pg.Pwd, sourceProfile.ConnCloudSQL.Pg.Db)
		}
		config, err := pgx.ParseConfig(dsn)
		if err != nil {
			return nil, errors.New("cannot parse connection configuration")
		}
		instanceName := fmt.Sprintf("%s:%s:%s", sourceProfile.ConnCloudSQL.Pg.Project, sourceProfile.ConnCloudSQL.Pg.Region, sourceProfile.ConnCloudSQL.Pg.InstanceName)
		config.DialFunc = func(ctx context.Context, network, instance string) (net.Conn, error) {
			return d.Dial(ctx, instanceName, opts...)
		}
		dbURI := stdlib.RegisterConnConfig(config)
		db, err := sql.Open("pgx", dbURI)
		if err != nil {
			return nil, fmt.Errorf("sql.Open: %w", profiles.SanitizeConnectionError(err))
		}
		if err = db.Ping(); err != nil {
			return nil, fmt.Errorf("failed to connect to source database: %w", profiles.SanitizeConnectionError(err))
		}
		return postgres.InfoSchemaImpl{
			Db:                 db,
			MigrationProjectId: migrationProjectId,
			SourceProfile:      sourceProfile,
			TargetProfile:      targetProfile,
		}, nil
	default:
		return nil, fmt.Errorf("driver %s not supported", driver)
	}
}

func (gi *GetInfoImpl) GetInfoSchema(migrationProjectId string, sourceProfile profiles.SourceProfile, targetProfile profiles.TargetProfile) (common.InfoSchema, error) {
	connectionConfig, err := ConnectionConfig(sourceProfile)
	if err != nil {
		return nil, err
	}
	driver := sourceProfile.Driver
	switch driver {
	case constants.MYSQL:
		db, err := sql.Open(driver, connectionConfig.(string))
		dbName := getDbNameFromSQLConnectionStr(driver, connectionConfig.(string))
		if err != nil {
			return nil, profiles.SanitizeConnectionError(err)
		}
		if err = db.Ping(); err != nil {
			return nil, fmt.Errorf("failed to connect to source database: %w", profiles.SanitizeConnectionError(err))
		}
		return mysql.InfoSchemaImpl{
			DbName:             dbName,
			Db:                 db,
			MigrationProjectId: migrationProjectId,
			SourceProfile:      sourceProfile,
			TargetProfile:      targetProfile,
		}, nil
	case constants.POSTGRES:
		db, err := sql.Open(driver, connectionConfig.(string))
		if err != nil {
			return nil, profiles.SanitizeConnectionError(err)
		}
		if err = db.Ping(); err != nil {
			return nil, fmt.Errorf("failed to connect to source database: %w", profiles.SanitizeConnectionError(err))
		}
		return postgres.InfoSchemaImpl{
			Db:                 db,
			MigrationProjectId: migrationProjectId,
			SourceProfile:      sourceProfile,
			TargetProfile:      targetProfile,
		}, nil
	case constants.SQLSERVER:
		db, err := sql.Open(driver, connectionConfig.(string))
		dbName := getDbNameFromSQLConnectionStr(driver, connectionConfig.(string))
		if err != nil {
			return nil, profiles.SanitizeConnectionError(err)
		}
		if err = db.Ping(); err != nil {
			return nil, fmt.Errorf("failed to connect to source database: %w", profiles.SanitizeConnectionError(err))
		}
		return sqlserver.InfoSchemaImpl{DbName: dbName, Db: db}, nil
	case constants.ORACLE:
		db, err := sql.Open(driver, connectionConfig.(string))
		dbName := getOracleSchemaOwner(sourceProfile, connectionConfig.(string))
		if err != nil {
			return nil, profiles.SanitizeConnectionError(err)
		}
		if err = db.Ping(); err != nil {
			return nil, fmt.Errorf("failed to connect to source database: %w", profiles.SanitizeConnectionError(err))
		}
		return oracle.InfoSchemaImpl{DbName: dbName, Db: db, MigrationProjectId: migrationProjectId, SourceProfile: sourceProfile, TargetProfile: targetProfile}, nil
	case constants.CASSANDRA:
		_, ksMetadata, err := ca.NewCassandraAccessor(sourceProfile)
		if err != nil {
			return nil, err
		}
		return cassandra.InfoSchemaImpl{
			KeyspaceMetadata: ksMetadata,
			SourceProfile:    sourceProfile,
			TargetProfile:    targetProfile,
		}, nil
	default:
		return nil, fmt.Errorf("driver %s not supported", driver)
	}
}
