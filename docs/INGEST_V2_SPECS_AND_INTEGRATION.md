# Ingest-v2 write path (OneLake / Fabric Private Link)

This document describes how the connector writes to Kusto through the `kusto-ingest-v2` Java SDK.
The path exists so that writes keep working where the service asks clients to use REST ingestion
and OneLake staging, for example Microsoft Fabric with Private Link. Behaviour follows the .NET
Kusto ingest SDK (`Kusto.Ingest.V2`).

## 1. Turning it on

The path is **off by default**. Open-source users keep the existing ingestion path unchanged.

| Option | Default | Meaning |
|---|---|---|
| `enableIngestV2` (hidden) | `false` | Allows the write to use ingest-v2 when the service asks for it. Set by the Fabric connector wrapper, the same way the read side sets `enableExportStorageApi`. |
| `storageTokenProviderClasspath` | none | Class implementing `com.microsoft.kusto.spark.datasink.StorageTokenProvider`. It returns the token used to upload CSV files to OneLake. Loaded only when `enableIngestV2` is `true`. It needs a constructor that takes the options map, like `tokenProviderClasspath`. |
| `ingestionFormat` | `CSV` | `CSV` or `Parquet` (any case). Parquet is only used with OneLake lake folders (see 5). When ingest-v2 may be used, any other value is rejected, and `Parquet` requires the `timeZone` option to be UTC because Parquet stores timestamps in UTC. |

## 2. Which path a write takes

```
enableIngestV2 = false                         -> existing path
writeMode = KustoStreaming                     -> existing path (the configuration API is not called)
a write setting marked (*) below               -> existing path (the configuration API is not called)
GET {dm}/v1/rest/ingestion/configuration fails -> existing path
service does not ask for both "Rest" ingestion
  and "Lake" upload (case-insensitive)         -> existing path
any other setting below                        -> existing path
otherwise                                      -> ingest-v2
```

The service decides the two values separately, and both are required. Private Link normally gives
"Rest" and "Lake". Outbound access protection without Private Link gives "Queue" and "Lake", so
those writes stay on the existing path, which cannot upload to OneLake. The reason is logged with
the configuration values.

`{dm}` is `ingestionUrl` when given, otherwise `https://ingest-<cluster host>`, the same URL the
existing path uses. The configuration is cached per DM URL and credentials (compared field by
field, including secrets that the connector's authentication equality ignores) for the service's
`refreshInterval` (at most 1 hour). Only one call per key runs at a time; other writers wait for
it. The first load is tried up to 3 times on transient errors and a failure is remembered for
10 seconds. If a later refresh fails, the last good configuration keeps being used and the refresh
is retried after 1 minute, so a short outage does not move writes back to the existing path.
The SDK client reads its configuration from this same cache.

Settings that keep the existing path:

- (*) a user-provided ingestion storage (`kustoIngestionStorageContainer`)
- (*) `ensureNoDuplicatedBlobs`
- an authentication ingest-v2 cannot use (for example user-prompt authentication)
- the service returned lake folders but no `storageTokenProviderClasspath` is configured (CSV)
- (*) both an inline CSV mapping and a mapping reference
- (*) an inline CSV mapping not in the connector's JSON form (`columnName`, `columnType`, `properties`)
- a lake folder that is not `https` on a known OneLake host: the hosts already trusted by the
  read side (`ContainerProvider.isSupportedApiOneLakeHost`), or a Private Link workspace host `{workspaceid}.z{xy}.{dfs|blob|onelake}.fabric.microsoft.com`
  (with an optional environment prefix such as `daily-`). Tokens are never sent to other hosts.
- Parquet together with any CSV mapping, `GenerateDynamicCsvMapping` or `addSourceLocationTransform`

## 3. What ingest-v2 does

Table creation, schema adjustment, the staging (temporary) table and its policies are prepared
exactly as in the existing path. Only the "upload and ingest" step changes.

1. **Upload targets.** OneLake when the service returns lake folders, otherwise storage containers.
   (The SDKs let `preferredUploadMethod` decide when both are returned; here it is always `Lake`.)
2. **CSV.** Each Spark partition writes gzipped CSV blobs with the existing serializer.
   - Storage containers: written with the container SAS returned by the service. Each new blob
     takes the container from the current (cached) configuration, so a SAS renewed by the service
     is picked up during long writes. A SAS that expires within 30 minutes is renewed first; if no
     newer one can be read, the task fails instead of starting a blob it may not finish.
   - OneLake: the lake folder URL is split like the .NET `LakeFolder` (`.dfs.` -> `.blob.`, first
     path segment is the container) and written with the token from `StorageTokenProvider`,
     in 4 MiB blocks with 4 parallel block uploads per blob.
   - A blob that reaches the size limit (`min(batchLimit MB, maxDataSize)`) is submitted with
     batching skipped, unless `disableFlushImmediately` is set; the last blob is batched normally.
     This matches the existing path. Sizes are counted in UTF-8 bytes of the uncompressed CSV
     (what the service checks against `maxDataSize`), and a blob is closed before a row would take
     it past `maxDataSize`. A single row larger than `maxDataSize` fails the write (without
     falling back to the existing path, which cannot ingest it either).
   - Blobs are submitted with `/v1/rest/ingestion/queued` in groups of at most `maxBlobsPerBatch`
     (capped at 20, the service limit per request). The limit is read again before each submit,
     so a limit lowered by the service during the write is respected.
   - A submit is retried (up to 5 attempts, jittered backoff, one 10-minute deadline) only when
     it cannot have been accepted: HTTP 429 without an operation id, or a connection that
     could not be opened. A submit whose outcome is unknown (a 5xx answer, which a gateway can
     send after the service accepted the request, a timed-out request, or the
     connection failed before the answer was read in full, even after a success status) is not
     resent, because the service may already have taken it and a resend would ingest the rows
     twice (reusing the source ids does not make the service skip duplicates). Such failures,
     certificate failures and any other answer read in full from the service fail the task.
     Nothing is resent once the task is cancelled.
3. **Parquet (OneLake only).** Spark writes the DataFrame over `abfss` into a new folder
   `spark-ingest-v2/<requestId>/<uuid>` under the lake folder, then the files are submitted in
   groups. The shared Spark/Hadoop configuration is not changed. Timestamps are written as UTC
   instants, so Parquet requires `timeZone` to be UTC (CSV writes them in `timeZone`).
4. **Ingestion properties.** `skipBatching`, drop-by/ingest-by/additional tags, `creationTime`,
   the mapping reference and the inline mapping are sent. `ingestIfNotExists` is checked by the
   connector (see section 5), not sent with the blobs.
   Tracking is turned on only for transactional writes, which need the status; queued writes
   do not ask for it, like the existing path.
5. **Queued mode** returns once all blobs are submitted, like the existing path. Operations are
   counted on the driver, not collected, so large writes do not grow driver memory.
6. **Transactional mode** waits for every operation, using one deadline for all of them
   (`timeout`). Status is read in parallel groups of 32; the write fails as soon as a group shows
   a failed or canceled blob or a permanent error (HTTP 400/401/403). An operation the service
   does not know yet (404 or all counts zero) is retried, but fails after 15 minutes of such
   answers in a row (another error, like a 503, starts the count again). The same limit applies
   to a 400/401/403 without a JSON body, like the service's 401 for an expired token, because a
   new token may still arrive. (The SDK hides the status of an empty answer that is marked as
   JSON; only `timeout` limits that one.)
   Then, like `FinalizeHelper`, merge is
   disabled on the staging table, extents are moved to the target and the staging table is dropped.
   If nothing was submitted, polling and the move are skipped and the staging table is dropped.
   Like the existing path, `pollingOnDriver` decides whether polling and the move run on the
   driver or in a one-task Spark job; the default runs them in Spark jobs.
   A synchronous write waits at most `timeout` for the whole finish. When that wait ends, the
   finish keeps running in the background and still owns the staging table, so the outcome is
   uncertain: check the destination before retrying. If disabling merge fails, nothing has been
   moved yet, so the staging table is dropped (and the write may be redone on the existing path,
   see below). If the move job fails or is canceled after it was started, the staging table is
   kept and the error says the commit is uncertain.
   When ingest-v2 fails during the write, the whole write is redone on the existing path only if
   no data can reach the target table twice: nothing was moved yet, and either nothing was
   submitted or the data went to the connector's own staging table. It
   is never redone after a cancel or interrupt, a timeout waiting for the configuration or for
   the finish, an uncertain commit, or a row too large for the service.
   Cleanup failures are logged and never replace the original error. A staging table the user
   named (`tempTableName`) is kept after a failed write, like the existing path. Once the data
   has been moved, failing to drop the staging table is only logged and the write succeeds.
7. **Async mode** (`isAsync`) runs the same steps in the background, without the synchronous
   `timeout` on the finish, and only logs errors. Background work inherits the caller's Spark job
   group, scheduler pool, local properties and context class loader.

## 4. Falling back to the existing path

If ingest-v2 fails, the write is retried on the existing path **only when that cannot load data
twice**:

- nothing was submitted yet, or
- the mode is transactional, the connector owns the staging table and moving extents has not
  started. The retry uses a new staging table name. The old staging table is dropped when no data
  was submitted; otherwise it is kept with an auto-delete policy
  (`stagingResourcesAutoCleanupTimeout`, default 7 days), because dropping it would let a late
  ingestion re-create it without one. Its rows never reach the target table.

Otherwise the error is returned to the caller. Async writes apply the same rules in the
background. If the retry fails
too, the ingest-v2 error is attached to it as a suppressed exception.

## 5. Known limits

- **Streaming** writes always use the existing path.
- **Parquet** needs OneLake lake folders. With storage containers the write falls back to CSV with
  a warning (the CSV fallback is refused when Spark's name binding and the CSV positional binding
  could differ). Parquet files are written over `abfss` with the Spark runtime's OneLake
  credentials, not with a SAS, so service
  containers whose SAS only allows writing (`sp=w`) are never used by Spark's Parquet writer; CSV
  uploads to such containers only need write access.
- **Staged files** in OneLake are not deleted by the connector. Neither the service nor the .NET
  SDK deletes them; folder retention should be managed on the Fabric side.
- **Spark task retries** can submit a partition's data twice: blobs submitted by a failed task
  attempt may still be ingested. The existing path has the same behaviour.
- **`ingestIfNotExists`** is checked on the driver against the target table's ingest-by tags.
  For transactional writes the check runs again after the ingestions finish, right before the
  move, so a write that finished meanwhile is not moved twice. The check and the move are not
  one step, so two writes with the same tag that finish at the same moment can both be moved.
  Before #526 the list was cleared before the check on both paths, so it never skipped.
- **SAS tokens are never logged by the connector.** Container URLs are removed from its log
  lines and error messages (`IngestV2Redaction`), errors from Spark tasks are cleaned before they
  reach Spark, and the storage library's own request logging is turned off for ingest-v2
  uploads (the existing path is unchanged). `kusto-ingest-v2` 0.0.2-beta logs only counts from
  the configuration, not its container URLs. In the shaded connector jar the SDK's logs
  currently go nowhere (its SLF4J finds no logger).
- **Token audience.** The SDK asks for `<dm url>/.default`. The connector follows the .NET
  `Kusto.Ingest.V2` client (`IngestHttpClient.AuthenticateAsync`) instead:
  - the ingestion endpoint must be a trusted Kusto endpoint (same check as the V1 path);
  - Entra ID credentials (application, certificate, managed identity, Key Vault) ask for
    `<KustoServiceResourceId>/.default` from `/v1/rest/auth/metadata`, with no MFA rewrite;
  - if that endpoint answers with an error status or no AAD details, the public default
    `https://kusto.kusto.windows.net` is used; if it cannot be reached, the write fails;
  - user tokens and token providers are used as given, so they must already be for that resource;
  - application, certificate and Key Vault credentials sign in at the login endpoint published by
    the same metadata (public cloud default if none), so sovereign clouds work as on the V1 path.
- **Sovereign clouds.** The SDK checks that the ingestion endpoint is trusted when a client is
  created, using the public cloud's list (`kusto-ingest-v2` 0.0.2-beta,
  `KustoBaseApiClient` init). Endpoints in other clouds fail that check, so their writes use the
  existing path.
- **Client name in service logs.** Ingest-v2 sends the same application name as the existing path
  (`Kusto.Kusto.Spark.Connector:<version>...`), so usage reports count both as one connector. It
  adds `|ingest:{v2}` at the end. On ingestion messages the marker shows which path sent the data.
  Do not count writes from other requests: the configuration is read (with the marker) before a
  write that ends up on the existing path, and table commands never carry it.
- **Private Link headers.** No extra S2S actor header is sent; the SDK makes it optional. Tested
  without it on a Fabric workspace with workspace Private Link (Fabric Runtime 2.0, daily
  environment): queued CSV, transactional CSV and Parquet writes each loaded 10,000 of 10,000
  rows. Other Private Link setups (tenant Private Link, outbound access protection) were not
  tested.

## 6. Classes (`com.microsoft.kusto.spark.datasink.v2`)

| Class | Role |
|---|---|
| `IngestV2ConfigurationProvider` | Reads and caches the ingestion configuration. |
| `IngestionConfig`, `UploadTargets` | Routing decision and target selection. Never prints URLs. |
| `IngestV2WriterOrchestrator` | Plan, run, fallback rules, transactional finish. |
| `IngestV2QueuedWriter` | Per-partition CSV upload and submit. `LakeFolderLocation` parsing. |
| `IngestV2ParquetWriter` | Parquet staging over `abfss` and submit. |
| `IngestV2RequestProperties` | Maps `SparkIngestionProperties` to ingest-v2 properties. |
| `IngestV2StatusTracker` | Waits for operations with one shared deadline. |
| `IngestV2ClientCache`, `IngestV2ClientProvider` | Cached queued ingest clients. |
| `IngestV2Authentication` | Maps connector authentication to Azure `TokenCredential`s. |
| `IngestV2FallbackException`, `IngestV2SubmittedOperation` | Fallback signal; serializable operation record. |

## 7. Wrapper checklist (azure-kusto-tools / Fabric)

1. Set `enableIngestV2=true` for writes.
2. Set `storageTokenProviderClasspath` to a provider that returns a OneLake storage token.
3. Validate on a Private Link workspace in both queued and transactional modes, and with
   `ingestionFormat=Parquet`.
