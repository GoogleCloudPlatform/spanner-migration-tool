---
layout: default
title: Oracle
parent: Data Type Conversion
nav_order: 6
---

# Schema migration for Oracle
{: .no_toc }

Spanner migration tool makes some assumptions while performing data type conversion from Oracle to Spanner.
There are also nuances to handling certain specific data types. These are captured below.

<details open markdown="block">
  <summary>
    Table of contents
  </summary>
  {: .text-delta }
1. TOC
{:toc}
</details>

## Data Type Mapping

The Spanner migration tool maps Oracle types to Spanner types as follows. The last
column shows the warning, if any, that the conversion report shows for a column of that type.

| **Oracle Type** | **Spanner Type (GoogleSQL)** | **Spanner Type (PostgreSQL dialect)** | **Report** |
|:---|:---|:---|:---|
| `NUMBER(p)`, `NUMBER(p,s)` with s ≤ 0 and p − s ≤ 18 | `INT64` | `bigint` | |
| other `NUMBER(p,s)` with s ≤ 9 and p − s ≤ 29 | `NUMERIC` | `numeric` | |
| `NUMBER` (no precision) and other `NUMBER(p,s)` | `NUMERIC` | `numeric` | GoogleSQL: precision could be lost, see [NUMBER](#number) |
| `INTEGER`, `INT`, `SMALLINT` | `INT64` | `bigint` | possible overflow, see [INTEGER and SMALLINT](#integer-and-smallint) |
| `FLOAT(p)` with p ≤ 53 | `FLOAT64` | `double precision` | |
| `FLOAT`, `FLOAT(p)` with p > 53, `REAL`, `DOUBLE PRECISION` | `FLOAT64` | `double precision` | precision could be lost, see [Floating point types](#floating-point-types) |
| `BINARY_FLOAT` | `FLOAT32` | `real` | |
| `BINARY_DOUBLE` | `FLOAT64` | `double precision` | |
| `DATE` | `TIMESTAMP` | `timestamp with time zone` | the source type has no time zone |
| `TIMESTAMP` | `TIMESTAMP` | `timestamp with time zone` | the source type has no time zone |
| `TIMESTAMP WITH TIME ZONE`, `TIMESTAMP WITH LOCAL TIME ZONE` | `TIMESTAMP` | `timestamp with time zone` | |
| `INTERVAL YEAR TO MONTH`, `INTERVAL DAY TO SECOND` | `STRING(MAX)` | `character varying` | uses more storage |
| `CHAR(n)`, `VARCHAR2(n)`, `NCHAR(n)`, `NVARCHAR2(n)` | `STRING(n)` | `character varying(n)` | |
| `CLOB`, `NCLOB`, `LONG`, `XMLTYPE` | `STRING(MAX)` | `character varying` | possible overflow |
| `RAW(n)` | `BYTES(n)` | `bytea` | PostgreSQL dialect: `bytea` has no length |
| `BLOB`, `LONG RAW` | `BYTES(MAX)` | `bytea` | possible overflow |
| `BOOLEAN` | `BOOL` | `boolean` | |
| `JSON` | `JSON` | `jsonb` | |
| `ROWID` | `STRING(MAX)` | `character varying` | |
| `UROWID` | `STRING(MAX)` | `character varying` | uses more storage |
| `SDO_GEOMETRY` | `STRING(MAX)` | `character varying` | |
| `VECTOR` | `ARRAY<FLOAT32>` | `character varying` | array migration not fully supported |
| `BFILE` | `STRING(MAX)` | `character varying` | no appropriate Spanner type |

Types that the tool does not recognize map to `STRING(MAX)` (`character varying`) with the
"no appropriate Spanner type" warning, and the column is made nullable in Spanner.

## NUMBER

`NUMBER(p,s)` (and its synonyms `NUMERIC`, `DECIMAL` and `DEC`) is mapped by its precision
and scale:

* An integer type with at most 18 digits (scale 0 or negative, for example `NUMBER(10)` or
  `NUMBER(18,0)`) is mapped to `INT64`, which holds every such value.
* A type with at most 29 digits before the decimal point and at most 9 after it (for example
  `NUMBER(19)` or `NUMBER(12,2)`) is mapped to `NUMERIC`, which holds every such value.
* `NUMBER` without a precision, and any other `NUMBER(p,s)` (for example `NUMBER(38,10)`),
  is mapped to `NUMERIC`.
  [Spanner's GoogleSQL NUMERIC type](https://cloud.google.com/spanner/docs/reference/standard-sql/data-types#decimal_type)
  holds up to 29 digits before the decimal point and up to 9 after it, while an Oracle
  `NUMBER` holds up to 38 significant digits, so in GoogleSQL the report warns that precision
  could be lost. The PostgreSQL dialect's `numeric` has no such limit, so there is no warning
  there.

The PostgreSQL dialect does not support `numeric` primary key columns. A `NUMBER` primary key
column that is not mapped to `bigint` is mapped to `character varying` instead, with a
warning.

## INTEGER and SMALLINT

Oracle `INTEGER`, `INT` and `SMALLINT` are synonyms of `NUMBER(*,0)`: integers with up to 38
digits. The tool maps them to `INT64` (`bigint` in the PostgreSQL dialect), as these columns
mostly hold identifiers and counters that fit in 64 bits. `INT64` holds values up to
9,223,372,036,854,775,807 (19 digits), so the report warns about a possible overflow for each
such column, in both dialects. If a column can hold larger values, change its type to
`NUMERIC` (`numeric`) in the schema before migrating.

## Floating point types

Oracle `FLOAT(p)` is a floating point `NUMBER` whose precision `p` is given in binary digits.
`FLOAT64` covers its range, but holds only 53 binary digits of precision. `FLOAT(p)` with
`p` up to 53 is mapped to `FLOAT64` with no warning. `FLOAT` (which is `FLOAT(126)`),
`FLOAT(p)` with a higher precision, `REAL` (`FLOAT(63)`) and `DOUBLE PRECISION`
(`FLOAT(126)`) are also mapped to `FLOAT64`, and the report warns that precision could be
lost.

`BINARY_FLOAT` and `BINARY_DOUBLE` are IEEE 754 types and map to `FLOAT32` and `FLOAT64`.

A floating point primary key column is mapped to `NUMERIC` in GoogleSQL and to
`character varying` (with a warning) in the PostgreSQL dialect.

## Date and time types

Oracle `DATE` holds a date and a time of day, so it is mapped to `TIMESTAMP`, not to `DATE`.
`DATE` and `TIMESTAMP` store no time zone, while a Spanner `TIMESTAMP` is an absolute point in
time, so the report warns about the missing time zone (once per table, listing the affected
columns). Check how your application interprets these values.

`TIMESTAMP WITH TIME ZONE` and `TIMESTAMP WITH LOCAL TIME ZONE` values are migrated as the
same point in time. Spanner does not store the time zone, so the original time zone or offset
of each value is not kept.

Spanner has no interval type, so `INTERVAL YEAR TO MONTH` and `INTERVAL DAY TO SECOND` are
mapped to `STRING(MAX)`.

## Character types

`CHAR(n)`, `VARCHAR2(n)`, `NCHAR(n)` and `NVARCHAR2(n)` keep their length, in characters,
even when the Oracle column uses byte length semantics. `CLOB`, `NCLOB`, `LONG` and `XMLTYPE`
are mapped to `STRING(MAX)`. These types can hold more data than a Spanner `STRING` value
(2,621,440 characters), so the report warns about a possible overflow for each such column.

## Binary types

`RAW(n)` keeps its length as `BYTES(n)` in GoogleSQL. The PostgreSQL dialect's `bytea` type
has no length, so for `RAW(n)` columns the report warns that the source length limit is not
enforced in Spanner.

`BLOB` and `LONG RAW` are mapped to `BYTES(MAX)` (`bytea`). Spanner limits a `BYTES` value to
10 MiB ([Spanner limits](https://cloud.google.com/spanner/quotas#tables)), while these types
hold much larger values, so the report warns about a possible overflow for each such column.

`BFILE` columns point to files stored outside the database, whose content cannot be
migrated. They are mapped to `STRING(MAX)` with the "no appropriate Spanner type" warning, and
the column is made nullable in Spanner.

## Identity Columns

The tool maps Oracle identity columns (`GENERATED ALWAYS AS IDENTITY` and `GENERATED BY
DEFAULT AS IDENTITY`) to [Spanner IDENTITY
columns](https://cloud.google.com/spanner/docs/primary-key-default-value#identity-columns)
(`GENERATED BY DEFAULT AS IDENTITY (BIT_REVERSED_POSITIVE)`). The `START WITH` and
`INCREMENT BY` values of the Oracle column are not used. Set the SKIP RANGE and/or START
COUNTER WITH values to avoid duplicate key errors, as described for
[MySQL auto-increment columns](mysql.md#auto-increment-columns).

Spanner identity columns must be `INT64`. An identity column whose type is not mapped to
`INT64`, such as `NUMBER` without a precision or `NUMBER(19)` (see [NUMBER](#number)), keeps
its type and loses its identity, and the report warns about it:

* If the column is not part of the primary key, it is migrated as an ordinary column. To keep
  the identity, change the column type to `INT64` and set its Auto-Generation to IDENTITY.
* If the column is part of the primary key, the tool adds a new `INT64` identity column,
  `synth_id` by default, and makes it the primary key. The source primary key columns are kept,
  with a unique index on them.

Declare identity columns as `NUMBER(p)` with `p` up to 18, or as `INTEGER`, to have them
migrated as Spanner identity columns.
