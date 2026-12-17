# Upgrade duckdb-fp to DuckDB 2.0.1 LTS

## Recommendation

Release duckdb-fp 2.0.1 with the official Windows x64 library and the matching `duckdb.h`. Preserve the public `TDuckDBConnection` and `TDuckFrame` interfaces, direct Lazarus example launches and the current FPC 3.2.2 / Lazarus 4.0+ support floor. Treat the separately opt-in [C API v2](https://duckdb.org/docs/2.0/clients/c/v2/overview) as future work while its interface is unstable.

## What changes

The starting point is commit `6bc846d`, wrapper 1.5.5.1 and DuckDB 1.5.5. Comparing [the tagged 2.0.1 header](https://github.com/duckdb/duckdb/blob/v2.0.1/src/include/duckdb.h) with `c_header/duckdb_1.5.5.h` and the external names in `src/libduckdb.pas` gives the following scope.

| Area | Finding and proposed action |
| --- | --- |
| C functions | All 546 imported names remain. The only edits to existing prototypes are 13 explicit `(void)` parameter lists. Add `duckdb_create_timestamp_tz_ns` and `duckdb_get_timestamp_tz_ns` using the existing `duckdb_timestamp_ns` record. Expect 548 distinct imports. |
| Enums | Add `DUCKDB_TYPE_TIMESTAMP_TZ_NS = 42`, `DUCKDB_ERROR_DATA_CORRUPTION = 43` and `DUCKDB_ERROR_RESOURCE_IN_USE = 44`. Preserve existing ordinals and four-byte enum layout. |
| Header version | The 2.0.1 engine ships a default C API target of 1.5.6. Retain the default deprecated declarations used by `LoadFromResult`, including `duckdb_row_count` and `duckdb_value_*`. Check the new forward declarations and aliases before publishing a type count. |
| Binaries | All 15 tracked DLLs currently have the same SHA-256. Keep `dll/duckdb.dll` as the source for `tests/`, the 13 example folders and generated `example-bin/`. Guard against stale copies in CI. |
| Tests | CI expects 59 runs, 13 errors and zero failures. The two Pascal units declare distinct `EDuckDBError` classes. Check the actual exception types on 1.5.5 before treating any error as expected. |

The binding identifies Chet as its generator, but the repository has no generation preset. Preserve `cdecl`, pointer levels, library selection and existing Pascal names. See the [verification record](todo.md#verification-record) for binary and runtime results.

## Implementation order

Follow the [task checklist](todo.md). Keep the baseline test fix separate so failures introduced by the upgrade are easy to identify.

1. **Establish the baseline.** Run the existing suite, resolve the exception ambiguity in tests and save a small 1.5.5 database fixture outside the source tree. Independently verify the candidate archive and DLL exports.
2. **Switch the engine.** Check the official header into `c_header/`, stage every library copy and update the exact runtime version test. Land the binary changes together. Then extend the low-level binding and exercise the new functions from Pascal.
3. **Verify behavior.** Run transaction, type conversion, CSV, Parquet and on-disk compatibility tests. Limit wrapper changes to demonstrated issues. Keep DuckDB's defaults and document relevant SQL changes.
4. **Prepare the release.** Verify the Windows CI matrix and all examples, then update metadata and migration notes using measured results. Release publication is a separate action.

## Release inputs

Use the [v2.0.1 release](https://github.com/duckdb/duckdb/releases/tag/v2.0.1) and its [published asset hashes](https://github.com/duckdb/duckdb/releases/expanded_assets/v2.0.1). The Windows x64 archive is [duckdb-shared-libs-windows-amd64.tar.gz](https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-shared-libs-windows-amd64.tar.gz). Its published SHA-256 is `d51f23831423b82418ee1d5bae324484f9fbe4a2c2424fa5b6be3392453c62ce`. Hash the extracted DLL separately. Verify the packaged header against the tag before using it.

## Compatibility and rollback

- **Files.** The [2.0 migration guide](https://duckdb.org/docs/2.0/operations_manual/migration) says existing files retain their storage version. New databases default to format 69, unreadable by DuckDB 1.x. Test both directions on disposable copies. Document explicit older storage versions for mixed deployments. Avoid changing application defaults or converting user databases.
- **Queries.** A statement error now aborts an explicit transaction. Verify rollback and connection reuse. Untyped `NULL` can keep its own type. Test both untyped and explicitly cast values. Include filtering on a 1.x file with nulls because [2.0.1 fixes a missed-row bug](https://duckdb.org/2026/11/20/announcing-duckdb-201).
- **Rollback.** Keep the 1.5.5.1 build, matching runtime and a pre-upgrade backup together. If validation fails, revert the binding, header and DLLs as a set. For files newly created in format 69, use a compatible export or restore a suitable backup before returning to 1.x. Reconcile any writes made since the backup.

## Completion criteria

The exact engine version loads from the test and example directories, every imported symbol resolves, and both Lazarus jobs pass with zero unexpected errors or failures. All 13 examples build and run against the new DLL. The migration notes identify the tested platform, storage limits and any confirmed changes to query results.
