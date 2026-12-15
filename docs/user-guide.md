# Kinetica NiFi Connector User Guide

**Version:** 7.2
**Compatibility:** Apache NiFi 2.7.0+, Java 21+, Kinetica 7.2+

## Table of Contents

1. [Overview](#overview)
2. [Requirements](#requirements)
3. [Installation](#installation)
4. [Building from Source](#building-from-source)
5. [Configuration](#configuration)
6. [Processors](#processors)
   - [PutKinetica](#putkinetica)
   - [PutKineticaFromFile](#putkineticafromfile)
   - [PutKineticaFromJSON](#putkineticafromjson)
   - [PutKineticaFromAvro](#putkineticafromavro)
   - [PutKineticaRecord](#putkineticarecord)
   - [GetKineticaToCSV](#getkineticatocsv)
   - [GetKineticaToJSON](#getkineticatojson)
   - [GetKineticaToAvro](#getkineticatoavro)
   - [QueryKineticaToCSV](#querykineticatocsv)
   - [QueryKineticaToJSON](#querykineticatojson)
   - [QueryKineticaToAvro](#querykineticatoavro)
   - [ListKineticaTables](#listkineticatables)
   - [ExecuteKineticaSQL](#executekineticasql)
7. [Schema Definition Format](#schema-definition-format)
8. [Example Dataflows](#example-dataflows)
9. [Performance Tuning](#performance-tuning)
10. [Troubleshooting](#troubleshooting)

---

## Overview

The Kinetica NiFi Connector provides a set of Apache NiFi processors for integrating with Kinetica, a high-performance analytics database. The connector enables:

- **Data Ingestion**: Load data from various sources (CSV, JSON, Avro, FlowFile attributes, or any format a NiFi Record Reader supports) into Kinetica tables
- **Real-time Streaming**: Monitor Kinetica tables for changes and stream new records
- **SQL Queries**: Execute SELECT queries and export results to CSV, JSON, or Avro
- **SQL Statements**: Run DDL and DML statements against Kinetica
- **Table Discovery**: List and discover tables with metadata
- **Data Lake Integration**: Export to Avro format for Spark, Hive, and other big data systems

### Key Features

- Full NiFi 2.7.0 compatibility with Java 21
- SSL/TLS support for secure connections
- Connection pooling for high throughput
- Streaming mode for large result sets (100K+ records)
- Automatic table creation from schema definitions or Avro schemas
- Batch processing with configurable sizes
- Retry logic with exponential backoff
- Comprehensive error handling
- Avro format support for data lake integration
- Full support for DECIMAL and ARRAY column types
- Configurable cluster discovery and failover behavior

---

## Requirements

| Component | Version |
|-----------|---------|
| Apache NiFi | 2.7.0 or later |
| Java | 21 or later |
| Kinetica | 7.2 or later |
| Maven | 3.8+ (for building) |

---

## Installation

### Option 1: Pre-built NAR File

1. Download `nifi-GPUdbNiFi-nar-7.2.x.y.nar` from a release on the
   [releases page](https://github.com/kineticadb/kinetica-connector-nifi/releases).
2. Copy it into NiFi's `extensions/` directory:
   ```bash
   cp nifi-GPUdbNiFi-nar-7.2.x.y.nar $NIFI_HOME/extensions/
   ```
   NiFi loads a NAR placed there while it runs, without a restart, and the
   Kinetica processors then appear in the *Add Processor* dialog.

`extensions/` is the default value of `nifi.nar.library.autoload.directory` in
`nifi.properties`; if that property has been changed, use the directory it names.
The NAR can instead go in `$NIFI_HOME/lib/`, which NiFi reads only at startup, so
NiFi must then be restarted.

To upgrade, replace the old NAR with the new one and restart NiFi.

### Option 2: Build from Source

See [Building from Source](#building-from-source) below. The NAR file is automatically
copied to the `dist/` directory during the build; install it as in Option 1, step 2.

---

## Building from Source

### Prerequisites

- Java 21 JDK
- Maven 3.8+
- Git

### Build Steps

```bash
# Clone the repository
git clone https://github.com/kineticadb/kinetica-connector-nifi.git
cd kinetica-connector-nifi

# Set Java 21
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

# Build the project (NAR is automatically copied to dist/)
mvn clean package -DskipTests

# The NAR file will be in:
# dist/nifi-GPUdbNiFi-nar-7.2.x.y.nar
# (also available at nifi-GPUdbNiFi-nar/target/)
```

### Running Tests

```bash
# Unit tests only
mvn test

# Integration tests (requires running Kinetica); -am also builds the
# processors module they test
mvn verify -pl integration-tests -am -Dkinetica.url=http://localhost:9191

# With authentication
mvn verify -pl integration-tests -am \
  -Dkinetica.url=http://localhost:9191 \
  -Dkinetica.username=admin \
  -Dkinetica.password=yourpassword
```

### Build Profiles

```bash
# Run code quality checks (PMD, SpotBugs)
mvn verify -Pquality

# Run security vulnerability scan (OWASP)
mvn verify -Psecurity
```

---

## Configuration

### Common Properties

All Kinetica processors share these connection properties:

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Server URL | Yes | - | Kinetica server URL (e.g., `http://localhost:9191`) |
| Table Name | Yes* | - | Table to write to or monitor (supports `schema.table_name` format) |
| Username | No | - | Authentication username |
| Password | No | - | Authentication password (sensitive) |
| Use SSL/TLS | No | false | Enable secure connections |
| Bypass SSL Certificate Check | No | false | Skip certificate validation (dev only) |
| Connection Timeout | No | 30 sec | Maximum wait to connect to a server, and for a node status check during failover |
| Socket Timeout | No | 60 sec | Maximum wait for a response to a request |
| Connection Pool Size | No | 4 | Number of pooled connections |
| Disable Auto Discovery | No | false | Disable automatic cluster node discovery |
| Disable Failover | No | false | Disable automatic failover to other nodes |

*Only on the Put and Get processors; the Query processors, ListKineticaTables
and ExecuteKineticaSQL name their tables in other properties

### Kinetica Head Node Configuration

When connecting through a Kinetica head node, you may need to disable auto-discovery
and failover to prevent the client from bypassing the head node:

```
Disable Auto Discovery: true
Disable Failover: true
```

This ensures all connections go through your Kinetica head node endpoint.

### Expression Language Support

A processor connects to one Kinetica cluster for its whole run, and a processor
that takes input can write each FlowFile to a different table. Expression
Language follows that split:

- **Evaluated against each FlowFile**: on the Put processors, *Table Name*,
  *Collection Name*, *Schema Definition*, *Avro Schema*, *Date Format* and
  *Timezone*; on PutKineticaRecord, *Table Name*; on the Query processors,
  *SQL Query*; on ExecuteKineticaSQL, *SQL Statement*.
- **Evaluated once, when the processor starts**: *Server URL*, *Username*,
  *Batch Size* and *Page Size*, and on the processors that take no input, the Get
  processors' *Table Name* and *Table Monitor URL* and ListKineticaTables'
  *Table Name Pattern*. These see environment variables, not FlowFile
  attributes.
- **Not supported**: *Password*, *Connection Pool Size* and the remaining
  properties.

Parameters (`#{...}`) work in any property. For example, to connect to a server
named by a parameter and write each FlowFile to a daily table named from its
attributes:

```
Server URL: #{kinetica.server}
Table Name: ${kinetica.table.prefix}_${now():format('yyyyMMdd')}
```

A Put processor looks a table up the first time a FlowFile names it, and if it
does not exist, creates it then from *Schema Definition* or *Avro Schema*,
evaluated against that FlowFile, as is *Collection Name*. A FlowFile whose
table name is invalid, or whose table does not exist and cannot be created, is
routed to failure.

---

## Processors

### PutKinetica

**Purpose**: Bulk loads FlowFile attributes to Kinetica.

Each FlowFile's attributes are mapped to table columns by name.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Batch Size | Yes | 500 | Records per batch |
| Schema Definition | No | - | Table schema in pipe-delimited format |
| Avro Schema | No | - | Table schema as Avro JSON (alternative to Schema Definition) |
| Collection Name | No | - | Optional collection/schema |
| Update on Existing PK | No | false | Update records with matching primary key |
| Replicate Table | No | false | Create replicated table |
| Date Format | No | - | Pattern for parsing dates (e.g., `yyyy/MM/dd HH:mm:ss`) |
| Timezone | No | System | Timezone for date parsing (e.g., `UTC`, `EST`) |

**Note**: If the table doesn't exist, either `Schema Definition` or `Avro Schema` must be
provided. `Schema Definition` takes precedence if both are set.

#### Relationships

- **success**: FlowFiles successfully written
- **failure**: FlowFiles that failed

#### Example Usage

For a table with columns `(id, name, value)`:

```
FlowFile Attributes:
  id = "123"
  name = "Product A"
  value = "99.95"
```

---

### PutKineticaFromFile

**Purpose**: Bulk loads delimited file contents (CSV, TSV) to Kinetica.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Delimiter | Yes | `,` | Field delimiter (`,`, `\t`, `|`) |
| Escape Character | No | `"` | Escape character |
| Quote Character | No | `"` | Quote character for fields |
| File Has Header | No | true | Skip first row as header |
| Skip Errors | No | true | Continue on invalid records |
| Batch Size | Yes | 500 | Records per batch |

#### Relationships

- **success**: Files successfully loaded
- **failure**: Files that failed or bad records (if Skip Errors=true)

#### Input Format

CSV file with columns matching the table schema:

```csv
id,name,value,timestamp
1,Product A,99.95,1703001600000
2,Product B,149.99,1703001700000
```

#### Performance Note

For large files (>1M rows), chunk into smaller files for optimal throughput.

---

### PutKineticaFromJSON

**Purpose**: Bulk loads JSON file contents to Kinetica.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| JSON Format | Yes | ARRAY | `ARRAY` or `NDJSON` (newline-delimited) |
| Skip Errors | No | true | Continue on invalid records |
| Batch Size | Yes | 500 | Records per batch |

#### Input Formats

**JSON Array** (`ARRAY`):
```json
[
  {"id": 1, "name": "Product A", "value": 99.95},
  {"id": 2, "name": "Product B", "value": 149.99}
]
```

**Newline-Delimited JSON** (`NDJSON`):
```json
{"id": 1, "name": "Product A", "value": 99.95}
{"id": 2, "name": "Product B", "value": 149.99}
```

NDJSON is recommended for large files as it supports streaming parsing.

---

### PutKineticaFromAvro

**Purpose**: Bulk loads Avro file contents to Kinetica.

Reads Avro container format files with embedded schema and inserts records into a Kinetica table.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Skip Errors | No | true | Continue on invalid records |
| Batch Size | Yes | 500 | Records per batch |
| Date Format | No | - | Pattern for parsing dates |
| Timezone | No | System | Timezone for date parsing |

#### Relationships

- **success**: Files successfully loaded
- **failure**: Files that failed

#### Input Format

Avro container format with embedded schema. The schema field names should match
the Kinetica table column names.

Example Avro schema:
```json
{
  "type": "record",
  "name": "ProductRecord",
  "namespace": "com.kinetica.example",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "name", "type": "string"},
    {"name": "price", "type": "double"},
    {"name": "quantity", "type": "int"}
  ]
}
```

#### Type Mapping

| Avro Type | Kinetica Type |
|-----------|---------------|
| `long` | Long |
| `int` | Integer |
| `double` | Double |
| `float` | Float |
| `string` | String |
| `bytes` | Bytes |
| `boolean` | Integer (0/1) |
| `array` | Array (JSON string) |
| Numeric to DECIMAL | DECIMAL (formatted string) |

#### DECIMAL and ARRAY Support

**DECIMAL columns**: Numeric values are automatically converted to properly
scaled decimal strings based on the column's precision and scale.

**ARRAY columns**: Avro arrays are converted to JSON array strings for storage
in Kinetica's ARRAY columns.

---

### PutKineticaRecord

**Purpose**: Inserts records in any format NiFi can read into a Kinetica table,
using a Record Reader controller service.

The reader, such as `JsonTreeReader`, `CSVReader` or `AvroReader`, parses the
incoming FlowFile and supplies its schema. The target table is the common
*Table Name* property, evaluated against each FlowFile.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Record Reader | Yes | - | Controller service that parses the incoming FlowFile |
| Batch Size | No | 10000 | Records sent to Kinetica per request |
| Update on Existing Primary Key | No | false | Overwrite an existing record with the same primary key; when `false`, such a record is rejected |
| Skip Records on Error | No | false | Skip a record that fails, and continue; when `false`, the first failing record fails the FlowFile |
| Create Table If Not Exists | No | false | Create the table from the reader's schema if it does not exist |

#### Relationships

- **success**: FlowFiles whose records were inserted
- **failure**: FlowFiles that could not be read or inserted

A FlowFile routed to failure may have been partly inserted: batches already sent
to Kinetica stay in the table.

#### Field Mapping

Record fields are matched to table columns by name, ignoring case. A field with
no matching column is ignored; a column with no matching field is left null,
which a non-nullable column rejects.

Values are converted to the column's type: booleans to `1` or `0`, dates, times
and timestamps to their text form for a `string` column (dates as `YYYY-MM-DD`,
times as `HH:MM:SS.mmm`) and to epoch milliseconds for a `long` column (a
date-time without a time zone is read in the NiFi JVM's time zone), and other
values through their string form where needed.

#### Table Creation

With *Create Table If Not Exists* set, a missing table is created from the
reader's schema when the first FlowFile arrives:

| Record Type | Kinetica Type |
|-------------|---------------|
| BOOLEAN, BYTE, SHORT, INT | int (booleans as 1 or 0) |
| LONG | long |
| FLOAT | float |
| DOUBLE, DECIMAL | double |
| STRING, CHAR | string |
| DATE | string, `date` property |
| TIME | string, `time` property |
| TIMESTAMP | long, `timestamp` property (epoch milliseconds) |
| ARRAY, MAP, RECORD, CHOICE | string |

A column is nullable when its record field is. The table has no primary key,
since a record schema does not name one; for a primary key, or any other column
property, create the table beforehand, for example with
[ExecuteKineticaSQL](#executekineticasql).

#### Output Attributes

| Attribute | Description |
|-----------|-------------|
| kinetica.inserted.count | Number of records sent for insertion |
| kinetica.failed.count | Number of records skipped or failed |
| kinetica.table.name | Target table |
| kinetica.insert.time_ms | Time taken in milliseconds (success only) |
| kinetica.error | Error message (failure only) |

---

### GetKineticaToCSV

**Purpose**: Monitors a Kinetica table for new records and outputs them as CSV.

Uses ZeroMQ table monitors for real-time notifications.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Table Monitor URL | Yes | - | ZeroMQ endpoint (e.g., `tcp://localhost:9002`) |
| Delimiter | No | `\t` | Output delimiter |

#### Relationships

- **success**: FlowFiles containing new records as CSV

#### Output Format

```csv
id|Long|primary_key	name|String|data	value|Double|data
1	Product A	99.95
2	Product B	149.99
```

Header includes column type information in Kinetica schema format.

---

### GetKineticaToJSON

**Purpose**: Monitors a Kinetica table for new records and outputs them as JSON.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Table Monitor URL | Yes | - | ZeroMQ endpoint |

#### Output Format

```json
[
  {"id": 1, "name": "Product A", "value": 99.95},
  {"id": 2, "name": "Product B", "value": 149.99}
]
```

---

### GetKineticaToAvro

**Purpose**: Monitors a Kinetica table for new records and outputs them as Avro.

Like the other Get processors, it subscribes to a table monitor when it starts,
and receives the records inserted from then on.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Table Monitor URL | Yes | - | ZeroMQ endpoint (e.g., `tcp://localhost:9002`) |
| Batch Size | Yes | 100 | Most records in one output FlowFile |
| Include Schema in Output | Yes | true | `true`: Avro container file with embedded schema; `false`: raw Avro binary records |

#### Relationships

- **success**: FlowFiles containing new records as Avro

#### Batching

Records wait in memory, in the order they arrived, until the processor runs.
Each run writes the oldest waiting records to one FlowFile, up to *Batch Size*
of them; the rest wait for the next run. For example, with a *Batch Size* of 100
and 300 records waiting, three runs write three FlowFiles of 100 records each.
After a run that wrote records, the processor runs again as soon as its
*Run Schedule* allows, so with the default of 0 sec those three FlowFiles are
written back to back. Records still waiting when the processor stops are
discarded.

#### Output Attributes

| Attribute | Description |
|-----------|-------------|
| record.count | Number of records in the FlowFile |
| mime.type | `application/avro-binary` |
| avro.schema | JSON representation of the Avro schema, also written when the schema is not embedded |

#### Type Mapping

The Avro schema is generated from the table: a record named after the table,
with dots replaced by underscores, in the namespace `com.kinetica.avro`.

| Kinetica Type | Avro Type |
|---------------|-----------|
| Long | `long` |
| Integer | `int` |
| Double | `double` |
| Float | `float` |
| String, including date, time and decimal columns | `string` |
| Bytes | `bytes` |

A nullable column becomes a union of `null` and its type.

---

### QueryKineticaToCSV

**Purpose**: Executes SQL SELECT queries and outputs results as CSV.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| SQL Query | Yes | - | SELECT query (supports Expression Language) |
| Page Size | No | 10000 | Records per page |
| Maximum Records | No | -1 | Limit results (-1 = unlimited) |
| Use Streaming Mode | No | false | Use server-side paging tables |
| Paging Table TTL | No | 300 | TTL for paging tables (seconds) |
| Delimiter | Yes | `,` | Output delimiter |
| Include Header | No | true | Include column names |
| Quote Character | No | `"` | Quote character |

#### Streaming Mode

Enable for queries returning >100K records. Uses Kinetica's server-side paging
tables:
- Avoids re-executing query for each page
- Better memory efficiency
- Automatic cleanup of temporary tables

#### Example

```sql
SELECT id, name, value
FROM products
WHERE category = '${category}'
ORDER BY value DESC
```

---

### QueryKineticaToJSON

**Purpose**: Executes SQL SELECT queries and outputs results as JSON.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| SQL Query | Yes | - | SELECT query |
| Page Size | No | 10000 | Records per page |
| Maximum Records | No | -1 | Limit results |
| Use Streaming Mode | No | false | Use server-side paging |
| JSON Format | Yes | ARRAY | `ARRAY` or `NDJSON` |
| Pretty Print | No | false | Format with indentation |

---

### QueryKineticaToAvro

**Purpose**: Executes SQL SELECT queries and outputs results as Avro.

Generates Avro container format files with embedded schema, suitable for
downstream Avro-compatible systems like Kafka, Spark, or HDFS.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| SQL Query | Yes | - | SELECT query (supports Expression Language) |
| Include Schema | No | true | Include schema in Avro container (false = raw binary) |
| Avro Namespace | No | com.kinetica | Namespace for generated Avro schema |
| Page Size | No | 10000 | Records per page |
| Maximum Records | No | -1 | Limit results (-1 = unlimited) |
| Use Streaming Mode | No | false | Use server-side paging tables |
| Paging Table TTL | No | 300 | TTL for paging tables (seconds) |

#### Relationships

- **success**: FlowFiles containing query results as Avro
- **failure**: Failed queries

#### Output Attributes

| Attribute | Description |
|-----------|-------------|
| mime.type | `application/avro-binary` |
| record.count | Number of records in output |
| avro.schema | JSON representation of Avro schema |

#### Type Mapping

| Kinetica Type | Avro Type |
|---------------|-----------|
| Long | `long` |
| Integer | `int` |
| Double | `double` |
| Float | `float` |
| String | `string` |
| Bytes | `bytes` |
| DECIMAL | `string` (formatted) |
| ARRAY | `array` (typed elements) |

#### DECIMAL and ARRAY Support

**DECIMAL columns**: Values are exported as properly formatted decimal strings
preserving precision and scale.

**ARRAY columns**: Kinetica's JSON array strings are parsed and converted to
typed Avro arrays. The array element type is determined from the column
metadata.

#### Example

```sql
SELECT id, name, price, tags
FROM products
WHERE category = 'electronics'
ORDER BY price DESC
```

Output: Avro container file with schema derived from query result columns.

---

### ListKineticaTables

**Purpose**: Lists tables in Kinetica and emits a FlowFile for each table.

Useful for dynamic table discovery and metadata-driven workflows.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| Table Name Pattern | Yes | `*` | Pattern to match (`*` = all, `schema.*` = schema) |
| Include Table Sizes | No | true | Include row counts |
| Include Child Tables | No | true | Include views, projections |
| Table Type Filter | No | - | Filter by type: `TABLE`, `VIEW`, `COLLECTION`, etc. |

#### Output Attributes

Each FlowFile includes:

| Attribute | Description |
|-----------|-------------|
| kinetica.table.name | Fully qualified table name |
| kinetica.table.schema | Schema/collection name |
| kinetica.table.type | TABLE, VIEW, COLLECTION, etc. |
| kinetica.table.row_count | Number of rows |
| kinetica.table.type_id | Kinetica type ID |
| kinetica.table.type_schema | Avro schema definition |

---

### ExecuteKineticaSQL

**Purpose**: Executes a SQL statement, such as DDL (`CREATE`, `ALTER`, `DROP`)
or DML (`INSERT`, `UPDATE`, `DELETE`), and reports the outcome in FlowFile
attributes.

To retrieve the rows of a `SELECT`, use the Query processors. This processor
takes the common connection properties except *Table Name*. *Socket Timeout*
sets how long to wait for a statement's response.

#### Properties

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| SQL Source | Yes | Property Value | Where the statement comes from: `Property Value` (the SQL Statement property), `FlowFile Content`, or `FlowFile Attribute` (the `sql.statement` attribute) |
| SQL Statement | No | - | The statement, when SQL Source is `Property Value`; supports Expression Language, evaluated against the incoming FlowFile |
| Fail on Error | No | true | `true`: a failed statement routes to failure; `false`: it routes to success, with the error in the attributes |
| Return Results as JSON | No | false | Replace the FlowFile content with the returned rows (see below) |

#### Running With and Without Input

With an incoming connection, the statement runs once for each FlowFile. Without
one, and with SQL Source set to `Property Value`, it runs every time the
processor is scheduled, each time in a new FlowFile, so set the *Run Schedule*
to how often the statement should run. The `FlowFile Content` and
`FlowFile Attribute` sources need an incoming FlowFile.

#### Relationships

- **success**: Statements that ran, and statements that failed when
  *Fail on Error* is `false`
- **failure**: Statements that failed, and FlowFiles that supplied no statement

#### Output Attributes

| Attribute | Description |
|-----------|-------------|
| kinetica.sql.status | `SUCCESS` or `ERROR` |
| kinetica.sql.statement | The statement, truncated to 1,000 characters |
| kinetica.sql.affected_rows | Number of rows affected (success only) |
| kinetica.sql.execution_time_ms | Time taken in milliseconds |
| kinetica.sql.error | Error message (`ERROR` only) |
| kinetica.sql.result_count | Number of rows the statement returned (*Return Results as JSON* only) |
| mime.type | `application/json` (*Return Results as JSON* only) |

#### Returned Rows

With *Return Results as JSON* set, a statement that returns rows replaces the
FlowFile content with the rows and the response's counts:

```json
{
  "countAffected" : 0,
  "totalRecords" : 2,
  "hasMoreRecords" : false,
  "records" : [ {
    "region" : "east",
    "total" : 1250.5
  }, {
    "region" : "west",
    "total" : 980.0
  } ],
  "info" : { }
}
```

Binary column values are Base64 text. The server returns a limited number of
rows in one response; when the statement produced more, `hasMoreRecords` is
`true` and the rest are left out. For large results, use the Query processors,
which page through them.

#### Example

Delete old rows, with the cutoff taken from each incoming FlowFile:

```
SQL Source: Property Value
SQL Statement: DELETE FROM sales WHERE sale_date < '${cutoff.date}'
```

---

## Schema Definition Format

When creating tables automatically, use this format:

```
column1|type|annotation1|annotation2,column2|type|annotation,...
```

### Supported Types

| Type | Java Class | Notes |
|------|------------|-------|
| `String` | String | Variable-length text |
| `Long` | Long | 64-bit integer |
| `Integer` / `Int` | Integer | 32-bit integer |
| `Double` | Double | 64-bit floating point |
| `Float` | Float | 32-bit floating point |
| `Bytes` | ByteBuffer | Binary data |

### Extended Types (via Annotations)

| Extended Type | Base Type | Annotations | Description |
|---------------|-----------|-------------|-------------|
| DECIMAL | String | `decimal(precision,scale)` | Fixed-point decimal numbers |
| ARRAY | String | `array(element_type)` | Arrays stored as JSON |
| TIMESTAMP | Long | `timestamp` | Milliseconds since epoch |
| DATE | String | `date` | Date in YYYY-MM-DD format |
| TIME | String | `time` | Time in HH:MM:SS format |
| DATETIME | String | `datetime` | Combined date and time |
| IPV4 | String | `ipv4` | IPv4 address |
| UUID | String | `uuid` | UUID string |
| WKT | String | `wkt` | Well-Known Text geometry |

### Common Annotations

| Annotation | Description |
|------------|-------------|
| `data` | Standard data column |
| `primary_key` | Primary key column |
| `timestamp` | Timestamp column |
| `store_only` | Store but don't index |
| `text_search` | Enable text search |
| `nullable` | Allow null values |

### Examples

**Simple table:**
```
id|Long|primary_key,name|String|data,value|Double|data
```

**With timestamps:**
```
id|Long|primary_key,event_time|Long|timestamp,message|String|data
```

**With text search:**
```
id|Long|primary_key,title|String|data|text_search,content|String|store_only|text_search
```

---

## Avro Schema for Table Creation

As an alternative to the pipe-delimited Schema Definition, you can use Avro JSON
schemas to define table structure. This is useful when you already have Avro
schemas from upstream systems like Kafka or data lakes.

### Avro Schema Example

```json
{
  "type": "record",
  "name": "SensorData",
  "fields": [
    {"name": "sensor_id", "type": "string"},
    {"name": "temperature", "type": "double"},
    {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "location", "type": ["null", "string"]}
  ]
}
```

### Avro to Kinetica Type Mapping

| Avro Type | Logical Type | Kinetica Type | Column Property |
|-----------|--------------|---------------|-----------------|
| `int` | - | Integer | data |
| `long` | - | Long | data |
| `float` | - | Float | data |
| `double` | - | Double | data |
| `boolean` | - | Integer | data, int8 |
| `string` | - | String | data |
| `bytes` | - | ByteBuffer | data |
| `long` | `timestamp-millis` | Long | data, timestamp |
| `long` | `timestamp-micros` | Long | data, timestamp |
| `int` | `date` | String | data, date |
| `int` | `time-millis` | String | data, time |
| `bytes` | `decimal` | String | data, decimal |

### Nullable Fields

Avro union types containing `null` are automatically marked as nullable in
Kinetica:

```json
{"name": "optional_field", "type": ["null", "string"]}
```

This creates a nullable String column in Kinetica.

### Complex Types

Complex Avro types (arrays, maps, nested records) are stored as JSON strings in
Kinetica:

```json
{"name": "tags", "type": {"type": "array", "items": "string"}}
```

---

## Example Dataflows

### 1. CSV File Ingestion

```
[GetFile] -> [PutKineticaFromFile] -> [LogAttribute]
                    |
                    +--[failure]--> [PutFile (bad records)]
```

Configuration:
- GetFile: Input directory with CSV files
- PutKineticaFromFile: Table name, delimiter, batch size

### 2. Real-time Table Monitoring

```
[GetKineticaToJSON] -> [SplitJson] -> [EvaluateJsonPath] -> [PutFile]
```

Configuration:
- GetKineticaToJSON: Table name, monitor URL
- SplitJson: Split array into individual records

### 3. Scheduled Data Export

```
[GenerateFlowFile] -> [QueryKineticaToCSV] -> [PutS3Object]
     (cron)
```

Configuration:
- GenerateFlowFile: CRON schedule
- QueryKineticaToCSV: SQL query with date range

### 4. Dynamic Table Processing

```
[ListKineticaTables] -> [QueryKineticaToJSON] -> [PutFile]
                              ^
                              |
                        (uses ${kinetica.table.name})
```

### 5. Avro File Ingestion

```
[GetFile] -> [PutKineticaFromAvro] -> [LogAttribute]
                    |
                    +--[failure]--> [PutFile (bad records)]
```

Configuration:
- GetFile: Input directory with Avro files
- PutKineticaFromAvro: Table name, batch size

### 6. Avro Export to Data Lake

```
[GenerateFlowFile] -> [QueryKineticaToAvro] -> [PutHDFS / PutS3Object]
     (cron)
```

Configuration:
- QueryKineticaToAvro: SQL query, Avro namespace, streaming mode for large
  exports
- Output: Avro container files compatible with Spark, Hive, Presto

---

## Performance Tuning

### Batch Size

| Use Case | Recommended Batch Size |
|----------|------------------------|
| Small records (<100 bytes) | 5,000 - 10,000 |
| Medium records (100-1000 bytes) | 1,000 - 5,000 |
| Large records (>1000 bytes) | 500 - 1,000 |

### Concurrent Tasks

- **PutKinetica processors**: 2-4 concurrent tasks
- **Query processors**: 1-2 concurrent tasks
- **Get processors**: 1 task (ZeroMQ single subscriber)

### Large File Handling

For files >1 million rows:
1. Chunk files before processing
2. Use `PutKineticaFromJSON` with NDJSON format
3. Enable streaming mode for queries

### Connection Pool Size

- Match to NiFi concurrent tasks
- Default of 4 works for most cases
- Increase for high-throughput scenarios

### Streaming Mode

Enable for:
- Queries returning >100,000 records
- Long-running exports
- Memory-constrained environments

---

## Troubleshooting

### Connection Issues

**Error**: `Failed to connect to Kinetica`

- Verify Server URL is correct
- Check network connectivity
- Confirm Kinetica is running
- Verify credentials if authentication is enabled

### SSL/TLS Issues

**Error**: `SSL handshake failed`

- Ensure `Use SSL/TLS` is enabled for HTTPS URLs
- For self-signed certificates, enable `Bypass SSL Certificate Check` (dev only)
- Verify certificate chain is valid

### Table Not Found

**Error**: `Table does not exist and no schema provided`

- Provide a Schema Definition to auto-create the table
- Or create the table manually in Kinetica first

### Type Conversion Errors

**Error**: `Invalid data type for column`

- Check that FlowFile attribute values match expected column types
- Use Date Format property for timestamp parsing
- Enable Skip Errors to continue processing on bad records

### Memory Issues

**Symptom**: OutOfMemoryError during large queries

- Enable Streaming Mode
- Reduce Page Size
- Set Maximum Records limit
- Increase NiFi heap size

### ZeroMQ Connection Leaks

**Symptom**: Too many open connections

- Ensure processors are properly stopped before reconfiguration
- Check NiFi logs for cleanup errors
- Restart NiFi if connections accumulate

### Debugging

Enable debug logging in NiFi's `logback.xml`:

```xml
<logger name="com.kinetica.nifi" level="DEBUG"/>
```

---

## Support

- **Issues**: https://github.com/kineticadb/kinetica-connector-nifi/issues
- **Kinetica Support**: https://support.kinetica.com/

---

## License

Apache License 2.0
