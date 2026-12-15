# GPUdb NiFi Connector Changelog

## Version 7.2

### Version 7.2.0.3 - 2026-12-15

#### Added
-   `ExecuteKineticaSQL` takes the *Disable Auto Discovery* and
    *Disable Failover* properties, to keep its statements on the given server.

#### Changed
-   `PutKineticaRecord` with *Create Table If Not Exists* creates a record's
    date, time and timestamp fields as Kinetica `date`, `time` and
    `timestamp` columns, where it created plain `long` columns. Tables that
    already exist are not affected.
-   `ExecuteKineticaSQL` no longer has the *Execution Timeout* property,
    which had no effect; a flow that sets it loads with the setting removed.
    To limit the wait for a statement's response, set *Socket Timeout*. It
    applies to each wait for data, not to the statement's total time.
-   Expression Language in the connection properties and in the properties of
    processors that take no input is evaluated once, when the processor starts,
    against environment variables, not FlowFile attributes: *Server URL*,
    *Username*, *Batch Size*, *Page Size*, and the Get processors' *Table Name*
    and *Table Monitor URL* and `ListKineticaTables`' *Table Name Pattern*.  To
    vary them, use parameters (`#{...}`) or environment variables, or one
    processor per setting.
-   The Put processors and `PutKineticaRecord` look up or create a table when the
    first FlowFile naming it arrives, not when the processor starts. A FlowFile
    whose table name is invalid, or whose table does not exist and cannot be
    created, is routed to failure; the processor no longer fails to start, or
    holds the FlowFile in its queue, for a table it cannot write.
-   The Query processors no longer have the *Table Name* property, which they
    required but never used; a flow that sets it loads with the setting removed.
-   Upgraded to Jackson 2.22.4
-   Upgraded to Avro 1.12.1
-   Upgraded to Kinetica Java API (`gpudb-api`) 7.2.3.34
-   The NAR now uses NiFi's standard services API NAR
    (`nifi-standard-services-api-nar`) as its parent, and no longer bundles the
    NiFi API, record API or logging libraries that NiFi provides. Every standard
    NiFi distribution includes that NAR; an installation that has removed it
    cannot load the connector until it is restored.

#### Fixed
-   *Socket Timeout* enabled as a request's response timeout; default 60 secs.
-   *Connection Timeout* switched from setting response timeout to connect
    timeout.
-   `ExecuteKineticaSQL` with *Return Results as JSON* now writes the returned
    rows under `records`, with `hasMoreRecords` set when the server returned
    fewer than the statement produced. The `kinetica.sql.result_count`
    attribute is the number of rows written, where it was the total number of
    records the statement produced.
-   `GetKineticaToAvro` now writes partial batches instead of always waiting for
    a full batch, to avoid losses via data starvation; batches will still be
    created for incoming data that exceeds the batch size.
-   `PutKineticaRecord` with *Create Table If Not Exists* now creates nullable
    columns where the corresponding record field is nullable.
-   *Table Name*, *Collection Name*, *Schema Definition*, *Avro Schema*,
    *Date Format* and *Timezone* on the Put processors, and *Table Name* on
    `PutKineticaRecord`, used their value from when the processor started, so
    FlowFile attributes in them were never seen. They are now evaluated against
    each FlowFile, and one processor can write to several tables.
-   The Get processors used *Table Monitor URL* as written, without evaluating
    its Expression Language.
-   *Connection Pool Size* and `PutKineticaRecord`'s *Batch Size* accepted
    Expression Language, then failed to start. *Batch Size* now evaluates it
    when the processor starts; *Connection Pool Size* takes none, and reports
    such a value as invalid.

#### Security
-   Libraries bundled in the NAR had known vulnerabilities; the NAR now bundles
    fixed versions, or no longer bundles the library:
    -   `jackson-databind` 2.22.4: CVE-2026-19032, CVE-2026-54512,
        CVE-2026-54513, CVE-2026-54514, CVE-2026-54515, CVE-2026-59888,
        CVE-2026-59889, CVE-2026-68497, CVE-2026-77310, CVE-2026-83557,
        CVE-2026-91776, CVE-2026-91777, GHSA-mhm7-754m-9p8w
    -   `jackson-core` 2.22.4: CVE-2026-68494, CVE-2026-89407, CVE-2026-89425
    -   `snappy-java` 1.1.10.9: CVE-2026-93451, CVE-2026-108106,
        CVE-2026-116590
    -   `httpcore5` 5.4.3: CVE-2026-54399
    -   `httpcore5-h2` 5.4.3: CVE-2026-54428
    -   `httpclient5` 5.6.4: CVE-2026-64607
    -   `json` 20260814: CVE-2026-59171
    -   `logback-core`, no longer bundled: CVE-2026-1225, CVE-2026-9828,
        CVE-2026-10532


### Version 7.2.0.2 - 2026-06-18

#### Added
-   Passing of connector name & version in HTTP User-Agent header.


### Version 7.2.0.1 - 2026-06-02

#### Added
-   Avro schema-driven table creation
-   Disable auto-discovery & failover connection parameters
-   Streaming/paging support for queries
-   Pre-built NAR file under `dist`

#### Changed
-   Upgraded from NiFi 2.0.0 to NiFi 2.7.0
-   Upgraded to Jackson 2.18.6
-   Upgraded to Avro 1.11.4
-   Common properties now configurable per-FlowFile


### Version 7.2.0.0 - 2026-05-31

#### Added
-   New processors:
    -   `ExecuteKineticaSQL`
    -   `ListKineticaTables`
    -   `PutKineticaFromAvro`
    -   `PutKineticaFromJSON`
    -   `PutKineticaRecord`
    -   `QueryKineticaToAvro`
    -   `QueryKineticaToCSV`
    -   `QueryKineticaToJSON`
-   SSL/TLS support for secure connections
-   Connection pooling for improved performance
-   Configurable timeouts for connection and socket operations
-   Expression Language support for dynamic configuration

#### Changed
-   Upgraded from NiFi 1.3.0 to NiFi 2.0.0
-   Upgraded from Java 7 to Java 21
-   Refactored package structure from
    `com.gisfederal.gpudb.processors.GPUdbNiFi` to
    `com.kinetica.nifi.processors`
-   Moved to 3-tier processor inheritance hierarchy for maintainability
-   Update README with comprehensive documentation

#### Fixed
-   CSV parser performance issue (10-100x improvement)
-   ZeroMQ connection leak in Get processors
-   Table name validation to prevent SQL injection
-   Null-safe utility methods



## Version 7.1

### Version 7.1.0.0 - 2020-07-27

#### Changed
-   Updated version to 7.1



## Version 7.0

### Version 7.0.3.0 - 2019-05-03

#### Changed
-   Updated the Kinetica Java API version to 7.0.3.0 to take advantage of
    recent changes (support for HA failover for multi-head I/O).


### Version 7.0.2.0 - 2019-04-12

#### Changed
-   Modified the PutKineticaFromFile processor to divert bad records/lines
    from CSV files to a failure relationship.



## Version 6.2

### Version 6.2.0 - 2018-05-16
-   Added the ability to customize the following for the PutKineticaFromFile
    processor (which loads a CSV file into Kinetica):
    -   Delimiter
    -   Quote character
    -   Escape character



## Version 6.1 - 2017-10-05

-   Maintenance



## Version 5.2 - 2016-06-25

-   Maintenance.



## Version 5.1 - 2016-05-06

-   Updated pom.xml and imports for new GPUdb API structure.



## Version 4.2 - 2016-04-11

-   Initial version
