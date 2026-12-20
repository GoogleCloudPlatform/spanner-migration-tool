// Copyright 2026 Google LLC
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
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/profiles"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/mysql"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/oracle"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/sqlserver"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/writer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func TestGetInfoSchemaForShard(t *testing.T) {
	targetProfile := profiles.TargetProfile{}
	gi := &GetInfoImpl{}

	t.Run("mysql shard", func(t *testing.T) {
		mockGetInfo := &MockGetInfo{}
		var gotProfile profiles.SourceProfile
		mockGetInfo.On("GetInfoSchema", "proj-1", mock.Anything, targetProfile).Run(func(args mock.Arguments) {
			gotProfile = args.Get(1).(profiles.SourceProfile)
		}).Return(mysql.InfoSchemaImpl{}, nil).Once()

		shard := profiles.DirectConnectionConfig{
			DataShardId: "shard-1",
			Host:        "127.0.0.1",
			Port:        "3306",
			User:        "root",
			Password:    "secret",
			DbName:      "mydb",
		}
		_, err := gi.getInfoSchemaForShard("proj-1", shard, constants.MYSQL, targetProfile, &profiles.SourceProfileDialectImpl{}, mockGetInfo)
		assert.NoError(t, err)
		assert.Equal(t, constants.MYSQL, gotProfile.Driver)
		assert.Equal(t, profiles.SourceProfileType(profiles.SourceProfileTypeConnection), gotProfile.Ty)
		assert.Equal(t, profiles.SourceProfileConnectionType(profiles.SourceProfileConnectionTypeMySQL), gotProfile.Conn.Ty)
		assert.Equal(t, "mydb", gotProfile.Conn.Mysql.Db)
		mockGetInfo.AssertExpectations(t)
	})

	t.Run("oracle shard with explicit schema", func(t *testing.T) {
		mockGetInfo := &MockGetInfo{}
		var gotProfile profiles.SourceProfile
		mockGetInfo.On("GetInfoSchema", "proj-1", mock.Anything, targetProfile).Run(func(args mock.Arguments) {
			gotProfile = args.Get(1).(profiles.SourceProfile)
		}).Return(oracle.InfoSchemaImpl{}, nil).Once()

		shard := profiles.DirectConnectionConfig{
			DataShardId: "ora-shard-1",
			Host:        "127.0.0.1",
			Port:        "1521",
			User:        "SHARD1",
			Password:    "secret",
			DbName:      "XEPDB1",
			Schema:      "APP_SCHEMA",
		}
		_, err := gi.getInfoSchemaForShard("proj-1", shard, constants.ORACLE, targetProfile, &profiles.SourceProfileDialectImpl{}, mockGetInfo)
		assert.NoError(t, err)
		assert.Equal(t, constants.ORACLE, gotProfile.Driver)
		assert.Equal(t, profiles.SourceProfileType(profiles.SourceProfileTypeConnection), gotProfile.Ty)
		assert.Equal(t, profiles.SourceProfileConnectionType(profiles.SourceProfileConnectionTypeOracle), gotProfile.Conn.Ty)
		assert.Equal(t, "XEPDB1", gotProfile.Conn.Oracle.Db)
		assert.Equal(t, "SHARD1", gotProfile.Conn.Oracle.User)
		assert.Equal(t, "APP_SCHEMA", gotProfile.Conn.Oracle.Schema)
		mockGetInfo.AssertExpectations(t)
	})

	t.Run("sqlserver shard", func(t *testing.T) {
		mockGetInfo := &MockGetInfo{}
		var gotProfile profiles.SourceProfile
		mockGetInfo.On("GetInfoSchema", "proj-1", mock.Anything, targetProfile).Run(func(args mock.Arguments) {
			gotProfile = args.Get(1).(profiles.SourceProfile)
		}).Return(sqlserver.InfoSchemaImpl{}, nil).Once()

		shard := profiles.DirectConnectionConfig{
			DataShardId: "mssql-shard-1",
			Host:        "127.0.0.1",
			Port:        "1433",
			User:        "sa",
			Password:    "shard-pass",
			DbName:      "Shard1DB",
		}
		_, err := gi.getInfoSchemaForShard("proj-1", shard, constants.SQLSERVER, targetProfile, &profiles.SourceProfileDialectImpl{}, mockGetInfo)
		assert.NoError(t, err)
		assert.Equal(t, constants.SQLSERVER, gotProfile.Driver)
		assert.Equal(t, profiles.SourceProfileType(profiles.SourceProfileTypeConnection), gotProfile.Ty)
		assert.Equal(t, profiles.SourceProfileConnectionType(profiles.SourceProfileConnectionTypeSqlServer), gotProfile.Conn.Ty)
		assert.Equal(t, "Shard1DB", gotProfile.Conn.SqlServer.Db)
		assert.Equal(t, "shard-pass", gotProfile.Conn.SqlServer.Pwd)
		mockGetInfo.AssertExpectations(t)
	})

	t.Run("unsupported driver", func(t *testing.T) {
		mockGetInfo := &MockGetInfo{}
		shard := profiles.DirectConnectionConfig{Host: "127.0.0.1", Port: "5432", User: "pg", Password: "p", DbName: "db"}
		_, err := gi.getInfoSchemaForShard("proj-1", shard, constants.POSTGRES, targetProfile, &profiles.SourceProfileDialectImpl{}, mockGetInfo)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not supported for sharded migration")
	})

	for _, driver := range []string{constants.MYSQL, constants.ORACLE, constants.SQLSERVER} {
		t.Run("invalid connection params for "+driver, func(t *testing.T) {
			mockGetInfo := &MockGetInfo{}
			invalidShard := profiles.DirectConnectionConfig{Host: "", User: "u", Password: "p", DbName: ""}
			_, err := gi.getInfoSchemaForShard("proj-1", invalidShard, driver, targetProfile, &profiles.SourceProfileDialectImpl{}, mockGetInfo)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "cannot parse connection configuration for shard")
		})
	}
}

func TestDataFromDatabaseForBulkMigration_RejectsNonMySQL(t *testing.T) {
	dd := &DataFromDatabaseImpl{}
	for _, driver := range []string{constants.ORACLE, constants.SQLSERVER} {
		t.Run(driver, func(t *testing.T) {
			sp := profiles.SourceProfile{
				Driver: driver,
				Ty:     profiles.SourceProfileTypeConfig,
				Config: profiles.SourceProfileConfig{
					ConfigType: constants.BULK_MIGRATION,
					ShardConfigurationBulk: profiles.ShardConfigurationBulk{
						DataShards: []profiles.DirectConnectionConfig{
							{DataShardId: "s1", Host: "127.0.0.1", Port: "1521", User: "u", Password: "p", DbName: "db"},
						},
					},
				},
			}
			_, err := dd.dataFromDatabaseForBulkMigration("proj-1", sp, profiles.TargetProfile{}, writer.BatchWriterConfig{}, internal.MakeConv(), nil, &MockGetInfo{}, nil)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "sharded data migration is currently only supported for MySQL")
		})
	}
}
