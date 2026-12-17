# DuckDB 2.0.1 upgrade checklist

See the [plan](plan.md) for scope, upstream links, the archive checksum and rollback guidance. Start in a clean Windows x64 checkout. Run these commands from the repository root in PowerShell 7 at each build checkpoint.

```powershell
lazbuild -B package/lazarus/duckdb_fp.lpk
lazbuild -B tests/DuckDB.FP.Tests.lpi
.\tests\DuckDB.FP.Tests.exe -a --format=plain
.\scripts\build-examples.ps1 -Clean
```

## Verification record

Tested on Windows x64 with FPC 3.2.2 and Lazarus 4.8. The original runner exited 2 with 13 uncaught DataFrame exceptions. Correcting the handlers exposed a CSV output failure. After the fix, all 59 baseline tests passed on 1.5.5.

The extracted DLL matched all 548 imports. C and Pascal probes agreed on the size, alignment and offsets of 24 records. The clean 2.0.1 build passed all 65 tests and ran all 13 examples. The two CSV demos loaded 150 and 32 rows respectively. HeapTrc reported zero unfreed Pascal blocks after 500 failed queries and successful connection reuse.

The 1.5.5 fixture returned IDs 1 and 3 under the nullable filter in both engines. After inserting ID 4 with 2.0.1, 1.5.5 read IDs 1, 3 and 4. Both engines opened a new file created with explicit 1.5.5 compatibility. The old engine rejected a new default file, reporting version 999 in its diagnostic. Check for incompatibility without depending on the numeric message.

The [hosted Windows matrix](https://github.com/ikelaiah/duckdb-fp/actions/runs/50134994372) passed on Lazarus 4.0 and stable (4.4) with FPC 3.2.2. Both jobs ran 65 tests with zero errors or failures and ran all 13 examples. Each downloaded artifact contained the expected 13 programs, seven sample files and the verified DuckDB DLL.

## 1. Establish a reliable 1.5.5 baseline

Medium scope. No dependencies. Files include `tests/duckdb.freepascal.cases.pas` and `.github/workflows/ci.yml`.

- [x] Run the commands above before editing. Record the loaded version, toolchain, all 59 test outcomes and the names and exception classes of any errors. Create a closed 1.5.5 database with known IDs, typed data and nullable rows for task 7. Save the expected query results.
- [x] Check the 13 negative tests against their actual exception classes. Qualify `DuckDB.DataFrame.EDuckDBError` or `DuckDB.Wrapper.EDuckDBError` as appropriate. Preserve the public classes and fail tests on missing or wrong exceptions.
- [x] Verify all 59 tests pass on 1.5.5 with zero errors and failures. Make CI check the runner exit code, nonempty complete test count and zero errors and failures. Update the count with each added test.

## 2. Check the 2.0.1 release inputs

Small scope. Independent of task 1. Use a temporary staging directory and read `src/libduckdb.pas`.

- [x] Verify the archive SHA-256 against the [plan](plan.md). Check the extracted DLL architecture and hash, compare the header with the upstream tag and record provenance.
- [x] Compare the DLL export table with all 548 expected function names, including deprecated accessors. Check C record sizes, alignment and offsets against Pascal for `duckdb_result`, `duckdb_timestamp_ns` and other records passed by value.
- [x] Verify a staged program can report `v2.0.1`, connect, fetch `SELECT 42` and release the result. Investigate any missing exports or mismatched layouts before replacing files.

**Checkpoint A** — [x] The old suite is trustworthy, the fixture is preserved and the new DLL passes the isolated checks.

## 3. Switch all Windows runtime copies together

Depends on 1 and 2. Stage the following small batches as one atomic runtime update. Keep a single verified source for every copy.

- [x] Replace the previous header with `c_header/duckdb_2.0.1.h`, update `dll/duckdb.dll` and `tests/duckdb.dll`, and require exactly `v2.0.1` in `TestDuckDBLibraryVersion`.
- [x] Refresh the DLLs in `CreateInMemoryDuckDB`, `Demo01`, `Demo02` and `DemoWrapper04`.
- [x] Refresh the DLLs in `DuckFrameBasicAnalysis`, `DuckFrameFromBlank`, `DuckFrameFromCSV`, `DuckFrameFromDuckDB` and `LoadFromDuckDB_C_API_Result`.
- [x] Refresh the DLLs in `LoadSampleData`, `ReadCSVToDuckFrame`, `SaveToCSV` and `UnionDuckFrames`.
- [x] Verify all 15 tracked hashes against the extracted DLL in `.github/workflows/ci.yml`. Rebuild and run the existing tests and `Demo01` in its own folder. Record and isolate any regressions before proceeding.

## 4. Complete the Pascal binding

Medium scope. Depends on 3. Files include `src/libduckdb.pas`, the test cases and CI workflow.

- [x] Apply the two function and three enum additions from the plan. Check the header's default declarations, Pascal aliases, existing API constants and C calling conventions.
- [x] Compare the distinct external names with the default header and DLL exports. Require 548 matches with no omissions or duplicates. Retain the comparison procedure in the testing notes.
- [x] Verify the enum ordinals and round-trip a timestamp with sub-microsecond precision through both new calls. Compare the exact nanoseconds and destroy the owned value even on failure. Run the full suite.

**Checkpoint B** — [x] The package builds, the suite loads 2.0.1, both new calls work and all runtime copies match.

## 5. Test transaction failures and cleanup

Medium scope. Depends on 4. Files include `src/DuckDB.Wrapper.pas`, the test cases and CI workflow.

- [x] Test successful commit, a missing table inside an explicit transaction, rejection of another statement until rollback, and successful connection reuse. Check the exception type without relying on parser wording.
- [x] Trigger an insert failure midway through `WriteToTable` and verify no partial inserts. Inspect `Query` where `CheckError` currently precedes the result cleanup block. Ensure failed results are destroyed exactly once.
- [x] Run the full suite and repeat failing queries under leak diagnostics. Verify recovery with `QueryValue`.

## 6. Check DataFrame conversions and file readers

Medium scope. Depends on 4. Coordinate test case and CI edits with task 5. Review `src/DuckDB.DataFrame.pas`.

- [x] Test `SELECT NULL`, typed nulls, empty results, UTF-8 strings, dates and timestamps through `MapDuckDBType` and `LoadFromResult`. Verify actual values and column metadata.
- [x] Check the string fallback for the new timestamp type, including fractional precision. Document any limits. Avoid silently narrowing to `TDateTime`.
- [x] Run existing CSV and single/multiple Parquet tests plus the full suite. Confirm sample row counts, nulls and representative values against the baseline.

## 7. Exercise on-disk upgrades

Small scope. Depends on 1 and 4. Use disposable database copies and separate processes with version-matched DLLs.

- [x] Read the old fixture with 2.0.1. Verify filtered IDs including `IS NULL`, append a row, close, and confirm 1.5.5 can reopen the copy and see the new data.
- [x] Create a fresh default database in 2.0.1. Verify 2.0.1 can reopen it and 1.5.5 rejects format 69. Repeat with an explicit 1.5-compatible storage version and verify both versions can read it.

**Checkpoint C** — [x] Tasks 5–7 pass, with data and error behavior accounted for. Record the actual final test count.

## 8. Validate the examples and CI matrix

Small scope. Depends on 5–7. Review `scripts/build-examples.ps1` and `.github/workflows/ci.yml`.

- [x] Repeat the build commands on a clean local export.
- [x] Verify both hosted Windows jobs with Lazarus 4.0 and stable, including the test summary, exit status and uploaded example contents.
- [x] Run all 13 examples from a disposable copy of `example-bin/`. Supply input for `ReadLn`, set timeouts and inspect output for caught errors. Check the staged DLL hash and the version printed by `Demo01` and `Demo02`.

## 9. Prepare release metadata and user guidance

Depends on 8. Split the edits into two small documentation batches.

- [x] Set `package/lazarus/duckdb_fp.lpk` to 2.0.1 with build zero. Update `README.md`, `CONTRIBUTING.md` and `CHANGELOG.md` with tested versions, verified binding coverage, matched DLL requirements and storage rollback guidance.
- [x] Update `docs/TESTING.md`, `docs/TEST_RESULTS_EXPLANATION.md` and `docs/DuckDB.Wrapper.md` with reproducible checks, real test totals, transaction recovery and any observed compatibility changes.
- [x] Rebuild the package, check current instructions for stale 1.5.5 or expected-error claims, preserve historical changelog entries and run `git diff --check`.

**Final checkpoint** — [x] Review the release diff and evidence against the [completion criteria](plan.md#completion-criteria). Keep the prior package, runtime and test fixture available for rollback.
