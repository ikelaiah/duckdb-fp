<p align="center">
  <img src="docs/images/duckdb-fp-hero.svg" alt="duckdb-fp — a DuckDB wrapper for Free Pascal" width="820">
</p>

# 🦆 DuckDB for FreePascal: An Intuitive Database Wrapper

![FreePascal](https://img.shields.io/badge/FreePascal-3.2.2+-blue.svg)
![Lazarus](https://img.shields.io/badge/Lazarus-4.0+-green.svg)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0.1-orange.svg)
![License](https://img.shields.io/badge/License-MIT-yellow.svg)
![Version](https://img.shields.io/badge/Version-2.0.1-green.svg)
[![CI](https://github.com/ikelaiah/duckdb-fp/actions/workflows/ci.yml/badge.svg)](https://github.com/ikelaiah/duckdb-fp/actions/workflows/ci.yml)
[![Part of FP Toolkit](https://img.shields.io/badge/part%20of-FP%20Toolkit-1D3EC2.svg)](https://ikelaiah.github.io/fp-toolkit/)


A simple interface to work with DuckDB in FreePascal applications, featuring a DataFrame-like structure for handling query results similar to R or Python pandas.

> **Versioning** — duckdb-fp 2.0.1 bundles DuckDB v2.0.1 LTS. Wrapper-only fixes add a fourth digit.

<p align="center">
  <img src="docs/images/duckdb-fp-quickstart.svg" alt="Quickstart: load a CSV into a TDuckFrame, print it, and report the row count" width="820">
</p>

## 📚 Table of Contents

- [🦆 DuckDB for FreePascal: An Intuitive Database Wrapper](#-duckdb-for-freepascal-an-intuitive-database-wrapper)
  - [📚 Table of Contents](#-table-of-contents)
  - [✅ Project Status](#-project-status)
  - [🚀 Getting Started with DuckDB for FreePascal](#-getting-started-with-duckdb-for-freepascal)
    - [📋 Prerequisites](#-prerequisites)
    - [🔧Installation](#installation)
    - [🆕 Getting Started from Scratch](#-getting-started-from-scratch)
    - [🦆 Getting Started with DuckDB Tables](#-getting-started-with-duckdb-tables)
    - [📄 Getting Started with CSV Files](#-getting-started-with-csv-files)
    - [📄 Working with Parquet Files](#-working-with-parquet-files)
    - [🔍 Common Operations](#-common-operations)
      - [📊 Analyzing Data](#-analyzing-data)
      - [🔗 Combining DataFrames](#-combining-dataframes)
    - [🚨 Error Handling](#-error-handling)
    - [🚶 Next Steps](#-next-steps)
  - [🧱 Building the Examples](#-building-the-examples)
  - [📑 API Reference](#-api-reference)
  - [✨Features](#features)
  - [🤝 Contributing](#-contributing)
  - [📜 License](#-license)
  - [🙏 Acknowledgments](#-acknowledgments)


## ✅ Project Status

- Bindings for all 548 functions in DuckDB 2.0.1's `duckdb.h`, including deprecated accessors
- **65 tests, 0 errors, 0 failures**
- CI builds the package, runs the tests and exercises all 13 examples on pushes to main and pull requests
- Verified with FreePascal 3.2.2 and Lazarus 4.8 on Windows x64

If you run into a problem, please [open an issue](https://github.com/ikelaiah/duckdb-fp/issues) — bug reports and contributions are welcome.


## 🚀 Getting Started with DuckDB for FreePascal

This guide will help you get started with the DuckDB FreePascal wrapper, covering the most common use cases.

### 📋 Prerequisites

- FreePascal 3.2.2 or later
- Lazarus 4.0+ (to run examples and tests; developed and tested with 4.8)
- DuckDB v2.0.1 (Windows x64 DLL included)

### Upgrading from DuckDB 1.x

Rebuild your project and replace any old DLL beside the executable. Back up your database before switching. Existing 1.x files retain their storage version when written by 2.0.1. **New databases use a format that 1.x cannot read by default.** If older clients still need access, create the file with an explicit storage version, for example `ATTACH 'shared.db' AS shared (STORAGE_VERSION 'v1.5.5')`.

For rollback, restore the previous executable and library together. Use a compatible copy or a backup for databases created with 2.0 defaults. See the [DuckDB migration guide](https://duckdb.org/docs/2.0/operations_manual/migration) for storage and SQL changes, including transaction errors and untyped `NULL` columns.

### 🔧Installation

1. Add these files to your project:
   - `src/DuckDB.Wrapper.pas`
   - `src/DuckDB.DataFrame.pas`
   - `src/DuckDB.SampleData.pas` (optional, for sample datasets)
   - `src/libduckdb.pas`

2. On Windows x64, copy `dll/duckdb.dll` beside your executable. Other platforms require a matching DuckDB 2.0.1 shared library.

3. Add the required units to your project:
```pascal
uses
  DuckDB.Wrapper, DuckDB.DataFrame;
```

### 🆕 Getting Started from Scratch

Create a new DataFrame with custom columns and add data:

```pascal
var
  DuckFrame: TDuckFrame;
begin
  // Create DataFrame with specified columns and types
  DuckFrame := TDuckFrame.CreateBlank(['Name', 'Age', 'City'],
                                    [dctString, dctInteger, dctString]);
  try
    // Add rows
    DuckFrame.AddRow(['John', 25, 'New York']);
    DuckFrame.AddRow(['Alice', 30, 'Boston']);
    
    // Display the DataFrame
    DuckFrame.Print;
    
    // Save to CSV if needed
    DuckFrame.SaveToCSV('output.csv');
  finally
    DuckFrame.Free;
  end;
end;
```

### 🦆 Getting Started with DuckDB Tables

Connect to a DuckDB database and query existing tables:

```pascal
var
  DB: TDuckDBConnection;
  Frame: TDuckFrame;
begin
  DB := TDuckDBConnection.Create;
  try
    // Connect to database (use ':memory:' for in-memory database)
    DB.Open('mydata.db');
    
    // Query existing table
    Frame := DB.Query('SELECT * FROM my_table');
    try
      // Basic operations
      Frame.Print;                    // Display data
      Frame.Describe;                 // Show statistical summary
      Frame.Info;                     // Show structure info
      
      // Basic analysis
      WriteLn('Row count: ', Frame.RowCount);
      
      // Access specific values
      WriteLn(Frame.ValuesByName[0, 'column_name']);
      
    finally
      Frame.Free;
    end;
  finally
    DB.Free;
  end;
end;
```

### 📄 Getting Started with CSV Files

Load data from CSV files and analyze it:

```pascal
var
  DF: TDuckFrame;

begin
  // Basic usage - default settings (has headers, comma delimiter)
  DF := TDuckFrame.CreateFromCSV('data.csv');
  try
    DF.Print;  // Display the data
    WriteLn;

    DF.Describe; // Show summary statistics
    WriteLn;

    DF.UniqueCounts('country').Print; // Show unique counts of country
  finally
    DF.Free;
  end;
end.
```

### 📄 Working with Parquet Files

Create a DataFrame from Parquet files:

```pascal
var
  Frame: TDuckFrame;
begin
  // Load single Parquet file
  Frame := TDuckFrame.CreateFromParquet('data.parquet');
  try
    Frame.Print;  // Display the data
  finally
    Frame.Free;
  end;
end;
```

Load multiple Parquet files as a single DataFrame:

```pascal
var
  Frame: TDuckFrame;
  Files: array of string;
begin
  SetLength(Files, 3);
  Files[0] := 'data1.parquet';
  Files[1] := 'data2.parquet';
  Files[2] := 'data3.parquet';
  
  // Load multiple files
  Frame := TDuckFrame.CreateFromParquet(Files);
  try
    WriteLn('Total rows: ', Frame.RowCount);
    Frame.Print;
  finally
    Frame.Free;
  end;
end;
```


### 🔍 Common Operations

#### 📊 Analyzing Data

```pascal
// Statistical summary
Frame.Describe;

// Structure information
Frame.Info;

// Missing value analysis
Frame.NullCount.Print;

// First/last rows
Frame.Head(5).Print;  // First 5 rows
Frame.Tail(5).Print;  // Last 5 rows

// Correlation analysis
Frame.CorrPearson.Print;  // Pearson correlation
Frame.CorrSpearman.Print; // Spearman correlation
```

#### 🔗 Combining DataFrames

```pascal
var
  Combined: TDuckFrame;
begin
  // Union with duplicate removal
  Combined := Frame1.Union(Frame2);
  
  // Union keeping all rows
  Combined := Frame1.UnionAll(Frame2);
  
  // Union modes:
  // umStrict - Requires exact column match
  // umCommon - Only common columns
  // umAll    - All columns (NULL for missing)
  Combined := Frame1.Union(Frame2, umCommon);
end;
```

### 🚨 Error Handling

Always use try-finally blocks and handle exceptions:

```pascal
try
  // Your DuckDB operations here
except
  on E: DuckDB.DataFrame.EDuckDBError do
    WriteLn('DataFrame error: ', E.Message);
  on E: DuckDB.Wrapper.EDuckDBError do
    WriteLn('DuckDB Error: ', E.Message);
  on E: Exception do
    WriteLn('Error: ', E.Message);
end;
```

### 🚶 Next Steps

- Check the [examples folder](examples/) for more detailed examples
- Read the API documentation for other features
- Check the [TESTING.md](docs/TESTING.md) file for information on how to run and maintain the test suite

## 🧱 Building the Examples

A single script builds every example project and collects the binaries, the DuckDB library, and the sample datasets into `example-bin/`:

```powershell
pwsh -File scripts/build-examples.ps1
```

Options:

```powershell
# release builds, fresh output folder, custom lazbuild
pwsh -File scripts/build-examples.ps1 -BuildMode Release -Clean -LazBuild C:\lazarus\lazbuild.exe
```

The compiled executables are placed in `example-bin/` together with `duckdb.dll` and `sample_data/`, so they can be run directly. A `build.log` with the full compiler output is written there as well.

## 📑 API Reference

- [DuckDB.Wrapper API Reference](docs/DuckDB.Wrapper.md)
- [DuckDB.DataFrame API Reference](docs/DuckDB.DataFrame.md)
- [DuckDB.SampleData API Reference](docs/DuckDB.SampleData.md)

## ✨Features

- **Native DuckDB Integration 🦆**
  - Seamlessly connect and interact with DuckDB databases for efficient data processing.

- **Comprehensive DataFrame Operations 📊**
  - Perform operations similar to pandas (Python) or data frames (R), enabling intuitive data manipulation.

- **File Handling 📁**
  - **CSV Files:**
    - Read CSV files with automatic type inference (`TDuckDBConnection.ReadCSV`).
    - Save DataFrames to CSV with RFC 4180 compliance (`TDuckFrame.SaveToCSV`).
  - **Parquet Files:**
    - Load single or multiple Parquet files into a DataFrame (`TDuckFrame.CreateFromParquet`).

- **Data Analysis Capabilities 🔍**
  - **Basic Statistics:**
    - Calculate mean, standard deviation, minimum, maximum, and quartiles (`Describe`).
  - **Correlation Analysis:**
    - Compute Pearson (`CorrPearson`) and Spearman (`CorrSpearman`) correlation matrices.
  - **Frequency Counts:**
    - Generate frequency counts of unique values (`ValueCounts`).
    - Count the number of unique entries in a column (`UniqueCounts`).
  - **Missing Value Handling:**
    - Remove rows with any null values (`DropNA`).
    - Fill null values with a specified value (`FillNA`).

- **DataFrame Combination Techniques 🔗**
  - **Join Operations:**
    - Perform joins with another DataFrame based on different join modes (`Join`).
  - **Union Operations:**
    - Combine DataFrames and remove duplicates (`Union`).
    - Combine DataFrames while keeping all rows, including duplicates (`UnionAll`).
    - Remove duplicate rows (`Distinct`).
  - **Flexible Union Modes:**
    - `umStrict`: Requires an exact match of column names and types.
    - `umCommon`: Includes only columns that exist in both DataFrames.
    - `umAll`: Includes all columns, filling missing values with `NULL` where necessary.

- **Data Access Methods 🔑**
  - Retrieve column information by index or name (`GetColumn`, `GetColumnByName`).
  - Access and modify data using row and column indices or names (`Values`, `ValuesByName`, `SetValue`).
  - Find the index of a column by its name (`FindColumnIndex`).

- **Data Manipulation Methods 🛠️**
  - **Row Operations:**
    - Clear all data from the DataFrame (`Clear`).
    - Add new rows with specified values (`AddRow`).
  - **Column Operations:**
    - Add new columns with specified names and types (`AddColumn`).
    - Rename existing columns (`RenameColumn`).
    - Select and retain specific columns (`Select`).
  - **Filtering and Sorting:**
    - Filter rows based on column values and comparison operators (`Filter`).
    - Sort DataFrames by one or multiple columns in ascending or descending order (`Sort`).

- **Sampling 📊**
  - Sample the first few rows (`Head`) or the last few rows (`Tail`) of the DataFrame.
  - Retrieve random samples of data either by count or percentage (`Sample`).

- **Descriptive Statistics and Information 📈**
  - Display a comprehensive statistical summary of the DataFrame (`Describe`).
  - Show basic information such as the number of rows, columns, data types, and memory usage (`Info`).
  - Count null values per column (`NullCount`).

- **Visualization 🎨**
  - Plot histograms for numeric columns to visualize data distribution (`PlotHistogram`).

- **Helper Methods 🧰**
  - **Type Conversion:**
    - Attempt to convert values from one data type to another (`TryConvertValue`).
  - **Statistical Calculations:**
    - Calculate statistical metrics for columns (`CalculateColumnStats`).
    - Determine specific percentiles within data (`CalculatePercentile`).

- **Pretty Printing ✨**
  - Display DataFrame contents in a formatted table with customizable row limits (`Print`).

- **Error Handling and Resource Management 🛡️**
  - Utilize try-finally blocks to ensure proper memory management.
  - Handle exceptions gracefully to maintain robust applications.

- **Flexible Data Loading 📥**
  - Load data from DuckDB result sets (`LoadFromResult`).
  - Support for both single and multiple Parquet files, facilitating scalable data processing.

- **Data Export 📤**
  - Export processed and analyzed data to CSV files, ensuring compatibility and ease of data sharing.

- **Integration with DuckDB Connection 🦆**
  - Directly query and manipulate data from DuckDB databases, enhancing data workflow efficiency.


## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📜 License

This project is licensed under the MIT License - see the [LICENSE.md](LICENSE.md) file for details.

## 🙏 Acknowledgments

- [DuckDB Team](https://duckdb.org/) for the amazing database engine.
- [Free Pascal Dev Team](https://www.freepascal.org/) for the Pascal compiler.
- [Lazarus IDE Team](https://www.lazarus-ide.org/) for such an amazing IDE.
- [rednose🇳🇱🇪🇺](https://discord.com/channels/570025060312547359/570025355717509147/1299342586464698368) of the [Unofficial Free Pascal discord server](https://discord.com/channels/570025060312547359/570091337173696513) for providing the initial DuckDB Pascal bindings via [Chet](https://discord.com/channels/570025060312547359/570025355717509147/1299342586464698368).
- The kind and helpful individuals on various online platforms such as;
    - [Unofficial Free Pascal discord server](https://discord.com/channels/570025060312547359/570091337173696513).
    - [Free Pascal & Lazarus forum](https://forum.lazarus.freepascal.org/index.php).
    - [Tweaking4All Delphi, Lazarus, Free Pascal forum](https://www.tweaking4all.com/forum/delphi-lazarus-free-pascal/).
    - [Laz Planet - Blogspot](https://lazplanet.blogspot.com/) / [Laz Planet - GitLab](https://lazplanet.gitlab.io/).
    - [Delphi Basics](https://www.delphibasics.co.uk/index.html).
