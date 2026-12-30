# Changelog

All notable changes to the Azure Kusto Spark Connector will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Version numbers follow the `{major}.{minor}.{patch}` scheme (e.g., `7.0.5`).
Tags are created as `v4.2_{version}` (Spark 4.2 / master), `v4.0_{version}` (Spark 4.0/4.1 / release/spark40; master before 7.1.7) and `v3.0_{version}` (Spark 3 / release/spark3).

## [Unreleased]

### Changed
- None

### Added
- None

### Fixed
- `ingestIfNotExists` in `SparkIngestionProperties` now skips the write when the target table already has a matching `ingest-by` tag. Previously the connector cleared the tags on the caller's properties before the check, so duplicate data was ingested
- The streaming sink (`KustoSinkProvider`) now rejects `ingestIfNotExists`. Every micro-batch reuses the same tags, so once the check above works, every batch after the first would be skipped silently
- A staging table supplied through `tempTableName` is now kept when a transactional write fails, as documented. Previously it was dropped if the failure happened after the Spark tasks finished

## [7.1.7] - 2026-11-20

### Changed
- master now targets Spark 4.2 and publishes `kusto-spark_4.2_2.13` (tags `v4.2_{version}`), built against Spark 4.2.1, Scala 2.13.18, Hadoop 3.5.0 and Netty 4.2.13.Final. Spark 4.0/4.1 maintenance continues on `release/spark40` with `kusto-spark_4.0_2.13` and `v4.0_{version}` tags (#534)
- Keep the patched Jackson 2.21.8 and Guava 33.8.0-jre versions from 7.1.6 (#527) on the Spark 4.2 line (#534)

### Added
- Spark 4.2 support (#534)

### Fixed
- Default distributed blob reads to ABFSS for Hadoop 3.5, reject unsupported WASB options, and support account-scoped SAS and SharedKey readback without changing unrelated storage accounts.
- Isolate blob readback from cached filesystem credentials, close read-owned clients, and re-export when cached storage credentials change. Migrate the tagged blob readback test to ABFSS.
- Impersonation (`;impersonate`) readback of a storage account now ignores explicit SAS/account-key settings the connector installed for that account in an earlier read (the shared settings stay in place for native readers), and explicit credentials take precedence over SAS token or key providers configured for that account.

## [7.1.6] - 2026-11-09

### Changed
- None

### Added
- None

### Fixed
- Bundled dependencies upgraded to patched versions to address known critical and high vulnerabilities: Netty 4.1.118.Final → 4.1.140.Final, Jackson 2.19.2 → 2.21.8, Guava 27.0-jre → 33.8.0-jre (#527)

## [7.1.5] - 2026-10-26

### Changed
- Distributed-read export submissions no longer use the generic command retry policy to replay ambiguous failures. Exhausted HTTP 429 submissions report a `FailedOperationException` with the original SDK exception retained as the cause (#520)
- Unrecognized or unreadable asynchronous operation states report a monitoring error rather than triggering failed-operation retries in shared write callers (#520)

### Added
- Log the OSS connector and Kusto Java SDK versions as searchable `Kusto.Spark.Connector:<version>|Kusto.Java.Client:<version>` identifiers at INFO once per class loader, with troubleshooting guidance (#523)

### Fixed
- Retry explicitly throttled distributed-read exports up to four total attempts per partition, with jittered exponential backoff and a shared per-partition timeout budget (#520)
- Isolate each export attempt's output and read/cache only successful attempt paths; stop blob-prefix existence checks after the first match (#520)
- Correct shared asynchronous polling timeout/error propagation and timer cleanup; preserve accepted operation IDs in post-submission timeout diagnostics and handle unavailable write-failure status text safely (#520)
- Default ingestion-test cleanup to the exact validated table so concurrent runs do not delete each other's tables (#520)

## [7.1.4] - 2026-09-23

### Changed
- None

### Added
- None

### Fixed
- Scope ABFS distributed read storage credentials to the storage account, so the token resolves on both the JVM and native readers and other ABFS accounts in the session are no longer forced into SAS auth (#514)

## [7.1.3] - 2026-09-08

### Changed
- None

### Added
- Opt-in Data Management export storage discovery for distributed reads, supporting Fabric Private Link while preserving existing read and ingestion behavior by default (#509)

### Fixed
- Retry export storage discovery promptly after transient API failures instead of caching legacy fallback for the full refresh interval (#509)
- Mask Azure access tokens in GitHub Actions build and release logs (#504)

## [7.1.2] - 2026-07-29

### Changed
- None

### Added
- None

### Fixed
- Read queries ending in a single-line comment (`// ...`) no longer disable the connector's appended operators. The generated `| take`, `| count`, `| evaluate estimate_rows_count()`, `| where`, and `| project` are now placed on a new line so a trailing comment cannot swallow them — fixing reads that failed with `E_QUERY_RESULT_SET_TOO_LARGE` on large results and a silent column-pruning corruption (#267)

## [7.1.1] - 2026-06-12

### Fixed
- Removed `/Files/` subfolder restriction from OneLake path validation — allows any subfolder (e.g., `/Ingestions/`)
- Removed `isOneLakeUrl` method and host string checks (simplification)

## [7.1.0] - 2026-06-10

### Changed
- Jackson ObjectMapper in `TransientStorageParameters.fromString` now accepts case-insensitive property names

### Added
- OneLake transient storage support for distributed reads (PR #491)
  - New `oneLakeUrl` field in `storageCredentials` JSON for Fabric OneLake URLs
  - Kusto exports via `.export to oneLakeUrl;impersonate`; Spark reads back over abfss with ambient AAD
  - Automatic `fs.azure.abfs.valid.endpoints` allowlisting for OneLake hosts
  - Supports both `https://` and `abfss://` URL formats (canonicalized internally)
- Cloud-agnostic OneLake host validation — supports internal/sovereign environments (e.g., `dfs.pbidedicated.windows-int.net`)
- Security: reject IP-literal, localhost, and single-label hosts for OneLake URLs
- Security: URL-decoded path traversal checks on workspace and artifact segments

### Fixed
- OneLake host validation no longer rejects valid internal/sovereign OneLake domains
- `validate()` now attempts `parseOneLake` as fallback instead of rejecting when derived fields are unpopulated

## [7.0.7] - 2026-05-28

### Changed
- None

### Added
- None

### Fixed
- Add commons-io as explicit compile-scope dependency to fix shading (resolves NoClassDefFoundError for `kusto_connector_shaded/org/apache/commons/io/IOUtils` on Fabric)

## [7.0.6] - 2026-05-11

### Changed
- Bump kusto-data and kusto-ingest SDK from 7.0.5 to 8.0.1
- Bump azure-sdk-bom from 1.3.2 to 1.3.6

### Added
- None

### Fixed
- Fix HTTP client timeout being 30s longer than expected (via SDK 8.0.1 fix)

## [7.0.5] - 2026-03-09

### Changed
- None

### Added
- Add documentation for troubleshooting (#461)

### Fixed
- Fix issue with CloudInfo cache (#466)
- Fix Hadoop and Spark config setup (#462, #463)
- Remove minimizeJar directive (#470)
- Fix Github release pipeline (#472)

## [7.0.3] - 2026-01-16

### Changed
- None

### Added
- None

### Fixed
- Fix version of Kusto SDK (#459)

## [7.0.2] - 2026-01-15

### Changed
- None

### Added
- New read option for storage protocol in distributed reads (#450)

### Fixed
- Whitelist storage to avoid Fabric error (#455)
- Fix for release pipeline for Spark 4 (#454)
- Correct the resilience and vavr lib versions (#452)
- Reformatted code to have SAS key checks (#458)

## [7.0.1] - 2025-11-12

### Changed
- None

### Added
- Syntax support for V11 engine for extents drop (#445)

### Fixed
- Remove V3 engine check (#439)
- Fix filter keys (#446)
