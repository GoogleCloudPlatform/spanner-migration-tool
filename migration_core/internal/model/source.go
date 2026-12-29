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

package model

// SourceDatabaseType is the kind of database to migrate from, such as MySQL.
type SourceDatabaseType string

// SourceDatabaseMySQL is the only source database supported so far.
const SourceDatabaseMySQL SourceDatabaseType = "mysql"

// SourceConfig lists the databases to migrate from. An unsharded source has one shard.
type SourceConfig struct {
	DatabaseType SourceDatabaseType `json:"database_type"`
	Shards       []Shard            `json:"shards"`
}

// Shard is one source database on its primary server.
type Shard struct {
	Host   string `json:"host"`
	Port   int    `json:"port,omitempty"`
	DBName string `json:"db_name"`
}
