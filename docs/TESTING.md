# Testing Guide

This document describes how to run and maintain the test suite for the DuckDB for FreePascal Library.

## Table of Contents
- [Prerequisites](#prerequisites)
- [Running Tests](#running-tests)
- [Test Structure](#test-structure)
- [Writing Tests](#writing-tests)
- [Common Issues](#common-issues)
- [Troubleshooting](#troubleshooting)

## Pre-requisites

- Lazarus 4.0 or higher (developed and tested with 4.8)
- FPC (Free Pascal Compiler) version 3.2.2 or higher, which includes `fpcunit` package. 
- DuckDB DLL v2.0.1 (bundled in `tests/` for Windows x64)

## Continuous Integration

The test suite runs automatically in GitHub Actions on every push to `main` and
on every pull request — see `.github/workflows/ci.yml`. The workflow builds the
Lazarus package, builds and runs the tests, and runs all examples on
Windows with Lazarus 4.0 and the stable release.

### Windows x64 verification

Run from the repository root in PowerShell 7. Use a fresh output directory so
previous sample databases and generated CSVs remain untouched.

```powershell
.\scripts\verify-duckdb.ps1
lazbuild -B package/lazarus/duckdb_fp.lpk
lazbuild -B tests/DuckDB.FP.Tests.lpi
.\tests\DuckDB.FP.Tests.exe -a --format=plain
.\scripts\build-examples.ps1 -OutputDir .\example-bin\verification
```

The verification script checks SHA-256 for the library in `dll/`, the test copy
and each example copy. It compares all 548 declarations in `duckdb.h` with the
external names in `libduckdb.pas` and resolves each export against the DLL.
The library comes from the [2.0.1 Windows AMD64 shared-library archive](https://github.com/duckdb/duckdb/releases/expanded_assets/v2.0.1).
The archive SHA-256 is `d51f23831423b82418ee1d5bae324484f9fbe4a2c2424fa5b6be3392453c62ce`.
The script contains the separate digest of the extracted DLL.

Run the 13 programs from the output directory, pressing Enter when prompted.
Inspect their output for caught errors even if the process succeeds. Both
`Demo01` and `Demo02` should print `v2.0.1`.

For cross-version testing use separate executables and matching libraries.
Create a table with nullable rows using 1.5.5, close it and copy the file.
Check `IS NULL` filters and append a row using 2.0.1, then reopen the copy
with 1.5.5. Also check a new default 2.0.1 database and one created with
`STORAGE_VERSION 'v1.5.5'`. Only the default new file should fail on 1.5.5.

## Compilation

From the `tests/` directory:

```bash
/path/to/Lazarus/lazbuild.exe -B DuckDB.FP.Tests.lpi
```

## Running Tests

### Full Test Suite

From the `tests/` directory:  

```bash
./DuckDB.FP.Tests.exe -a --format=plain
```

> **Note**
> - `-a` = run all tests
> - `--format=plain` = output in plain text
> - `--format=xml` = output in XML format

Run a specific test case

```bash
./DuckDB.FP.Tests.exe --suite=TestDistinct --format=plain
```

Run all tests in a specific test suite

```bash
./DuckDB.FP.Tests.exe --suite=TDuckDBDataFrameTest --format=plain
```


### Test Output
The test runner will output:

- Test progress
- Failed test details
- Test execution time
- Total tests run/passed/failed

## Test Structure

### Main Test Runner

- `tests/DuckDB.FP.Tests.lpr` runs the registered FPCUnit tests.

### Test Suites

- `DuckDB.FreePascal.Cases.pas`
  - Basic DataFrame operations
  - Data type conversions
  - Date/Time handling
  - CSV import/export
  - Column operations

### Test Data

- Test data is created in temporary directories
- Automatically cleaned up after tests complete
- Located in `FTempDir` during test execution

## Writing Tests

### Test Suites and Cases Template

> **Note**
> - Test Case = individual test  
> - Test Suite = collection of test cases

```pascal
type
  TNewTestSuite = class(TTestCase)
  private
    // Private declarations here, including helper methods
  protected
    // Protected declarations here
    procedure SetUp; override;
    procedure TearDown; override;
  published
    // Add tests here
    procedure TestNewFeature;
    // Add more tests here
  end;

implementation  

// Implement Setup and TearDown here

procedure TNewTestSuite.TestNewFeature;
var
  Frame: TDuckFrame;
begin
  Frame := CreateSampleFrame;
  try
    // Your test code here
    AssertEquals('Description', Expected, Actual);
  finally
    Frame.Free;
  end;
end;

// Add more implementation of tests here

initialization
  // Register the test suite
  // If the test suite is in the same file, register it after TDuckDBDataFrameTest
  RegisterTest(TDuckDBDataFrameTest); 
  RegisterTest(TNewTestSuite);
end.
```

### Best Practices

1. Always use try-finally blocks
2. Clean up resources (files, memory)
3. Use meaningful test names
4. Add comments explaining complex test scenarios
5. One assertion per test when possible

## Common Issues

### Memory Leaks

- Always free TDuckFrame instances
- Use `try-finally` blocks
- Clean up temporary files

### Type Conversion

- Be careful with date/time conversions
- Handle null values appropriately
- Check variant type conversions

### File Handling

- Use `FTempDir` for temporary files
- Clean up in `TearDown`
- Handle file path differences between OS

## Troubleshooting

### Common Error Messages

1. "Column not found"
   - Check column name case sensitivity
   - Verify column exists in frame

2. "Invalid type conversion"
   - Check data types match
   - Verify variant type handling

3. "Memory leak detected"
   - Look for missing Free calls
   - Check try-finally blocks

### Getting Help

- Check existing test cases for examples
- Open an issue on GitHub

## Contributing

- Write tests for new features
- Update tests for modified features
- Ensure all tests pass before submitting PR
- Add test cases for bug fixes

## Current Output

### Summary

```
Number of run tests: 65
Number of errors:    0
Number of failures:  0
```

CI requires exit code zero and the complete summary above. When adding tests,
update the expected total in `.github/workflows/ci.yml`. The [results guide](TEST_RESULTS_EXPLANATION.md)
explains how to check exceptions.

---

Last updated: 2026-12-18
