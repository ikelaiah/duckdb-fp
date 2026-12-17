# Reading the FPCUnit results

A successful run of the 2.0.1 suite exits with code zero and reports 65 tests, zero errors and zero failures. See the [testing guide](TESTING.md) for the commands.

A **failure** means an assertion did not hold. An **error** means an exception escaped a test. Both require investigation. Check the named test, exception class and message in the runner output.

## Negative tests

Tests ending in `_ShouldThrowException` deliberately trigger invalid operations. Each catches the expected class and calls `Fail` if the operation succeeds. For example, an invalid DataFrame column should raise `DuckDB.DataFrame.EDuckDBError`.

`DuckDB.Wrapper.EDuckDBError` is a separate class for connection and SQL failures. Qualify the unit when both are in scope. The previous tests caught the wrong class and CI accepted an error count of 13. The corrected tests catch their own exceptions and run all remaining assertions.

## Upgrade checks

If the version assertion fails, check the DLL next to the test executable. Run `pwsh -File scripts/verify-duckdb.ps1` from the repository root to compare the libraries and bindings. Rebuild with `lazbuild -B tests/DuckDB.FP.Tests.lpi` after changing the Pascal units.
