program DuckFrameFromCSV;

{$mode objfpc}{$H+}{$J-}

uses
  SysUtils, DuckDB.DataFrame, DuckDB.SampleData;

var
  DF, Counts: TDuckFrame;

begin
  try
    // Basic usage - default settings (has headers, comma delimiter)
    DF := TDuckFrame.CreateFromCSV(TDuckDBSampleData.GetSampleDataPath + PathDelim + 'iris.csv');
    try
      WriteLn('Successfully loaded CSV file');
      WriteLn;

      DF.Print;  // Display the data
      WriteLn;

      DF.Describe; // Show summary statistics
      WriteLn;

      Counts := DF.UniqueCounts('species');
      try
        Counts.Print;
      finally
        Counts.Free;
      end;
      WriteLn;

      DF.Info;   // Show structure information
      WriteLn;

    finally
      DF.Free;
    end;

  except
    on E: EDuckDBError do
      WriteLn('DuckDB Error: ', E.Message);
    on E: Exception do
      WriteLn('Error: ', E.Message);
  end;


  WriteLn('Press enter to quit ...');
  ReadLn;
end.
