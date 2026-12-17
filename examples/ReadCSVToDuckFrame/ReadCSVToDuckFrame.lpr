program ReadCSVToDuckFrame;

{$mode objfpc}{$H+}{$J-}

uses
  SysUtils,
  DuckDB.Wrapper,
  DuckDB.DataFrame,
  DuckDB.SampleData;

var
  DF: TDuckFrame;
  FilePath: string;

begin
  FilePath := TDuckDBSampleData.GetSampleDataPath + PathDelim + 'mtcars.csv';
  DF := TDuckDBConnection.ReadCSV(FilePath);
  try
    // Print the DataFrame
    DF.Print;
    // Print the DataFrame description
    DF.Describe;
  finally
    DF.Free;
  end;

  WriteLn('Press Enter to exit...');
  ReadLn;
end.
