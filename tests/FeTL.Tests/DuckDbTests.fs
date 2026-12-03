/// An example of a plug-in for DuckDB, with what the library gives: a file node, a sink and a handler.
module FeTL.Tests.DuckDbTests

open System
open System.IO
open System.Threading.Tasks
open DuckDB.NET.Data
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support

/// A question to DuckDB that gives one number. The engine answers it with its database.
type DuckNumber =
    | DuckNumber of sql: string
    interface IEffect<float>

/// A DuckDB database in a file.
type Duck(path: string) =
    let connection = new DuckDBConnection($"Data Source={path}")
    do connection.Open()

    // One connection, thus one statement at a time.
    let command (sql: string) (run: DuckDBCommand -> 'T) : 'T =
        lock connection (fun () ->
            use command = connection.CreateCommand()
            command.CommandText <- sql
            run command)

    let execute (sql: string) : unit = command sql (fun c -> c.ExecuteNonQuery() |> ignore)

    /// The result of a statement that gives one text, or null when it gives no row.
    let text (sql: string) : string =
        command sql (fun c ->
            match c.ExecuteScalar() with
            | null -> null
            | value -> string value)

    do execute "CREATE TABLE IF NOT EXISTS fetl_stamps (ident VARCHAR PRIMARY KEY, stamp VARCHAR)"

    member _.Execute(sql: string) : unit = execute sql

    /// The result of a statement that gives one number.
    member _.Number(sql: string) : float = float (text $"SELECT CAST(({sql}) AS DOUBLE)")

    /// A sink: the result of the code of the node is a SELECT statement, and the output is a table with the rows
    /// of that statement. The value of the node is the name of the table. The stamps are rows of a table.
    member _.Table: Sink<string> =
        { Stamp =
            fun slot _ ->
                match text $"SELECT stamp FROM fetl_stamps WHERE ident = '{slot.Ident}'" with
                | null -> Task.FromResult None
                | row -> Task.FromResult(Stamp.parse row)
          Save =
            fun slot trace select _ ->
                execute $"DELETE FROM fetl_stamps WHERE ident = '{slot.Ident}'"
                // One statement: the table exists only with all its rows.
                execute $"CREATE OR REPLACE TABLE {slot.Ident} AS {select}"
                // The content hash of a table does not change with the sequence of its rows.
                let content = Hash.ofText (text $"SELECT concat(count(*), ':', bit_xor(hash(t))) FROM {slot.Ident} AS t")
                // The text of a stamp: the trace of the build and the hash of the content.
                let stamp = Stamp.format { Trace = trace; Content = content }
                execute $"INSERT INTO fetl_stamps VALUES ('{slot.Ident}', '{stamp}')"
                Task.FromResult(slot.Ident, content)
          Load = fun slot _ -> Task.FromResult slot.Ident
          Previous = Sink.noPrevious }

    interface IDisposable with
        member _.Dispose() = connection.Dispose()

let number (sql: string) : Etl<float> = Etl.perform (DuckNumber sql)

[<TestClass>]
type DuckDbTests() =

    [<TestMethod>]
    member _.DuckDbIsASourceAFileWriterAndASink() =
        let root = tempFolder ()
        let store = LocalStore(Path.Combine(root, "lake"))
        let csvPath = Path.Combine(root, "trades.csv")
        use duck = new Duck(Path.Combine(root, "warehouse.duckdb"))
        let counter = Counter()

        // A source: a CSV file that DuckDB reads.
        let csv = Source.file csvPath

        // DuckDB writes a Parquet file to the address that the store gives.
        let trades =
            Etl.file "trades" csv store "parquet" (fun out ->
                etl {
                    let! file = csv
                    counter.Ran "trades"
                    do! out.WriteFile(fun path -> duck.Execute $"COPY (SELECT * FROM read_csv('{file.Path}')) TO '{path}' (FORMAT parquet)")
                })

        // DuckDB reads the Parquet file by its address, and the output is a table.
        let bySymbol =
            Etl.node "by_symbol" trades duck.Table (etl {
                let! parquet = trades
                counter.Ran "by_symbol"
                return $"SELECT symbol, sum(qty) AS qty FROM read_parquet('{parquet.Uri}') GROUP BY symbol"
            })

        // The engine answers a question with the database.
        let total =
            Etl.node "total" bySymbol (Sink.file store json) (etl {
                let! table = bySymbol
                counter.Ran "total"
                return! number $"SELECT sum(qty) FROM {table}"
            })

        let run () =
            let engine = Engine()
            engine.Handle(fun (DuckNumber sql) -> task { return duck.Number sql })
            wait (engine.Run total), engine

        let tables () = duck.Number "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE 'by_symbol_%'"
        let counts () = counter["trades"], counter["by_symbol"], counter["total"]

        File.WriteAllLines(csvPath, [ "symbol,qty"; "AAPL,10"; "MSFT,5"; "AAPL,1" ])
        let first, _ = run ()
        Assert.AreEqual(16.0, first)
        Assert.AreEqual((1, 1, 1), counts ())

        // The second run reads the stamps and runs no code.
        let second, engine = run ()
        Assert.AreEqual(16.0, second)
        Assert.AreEqual((1, 1, 1), counts ())
        Assert.AreEqual<Action list>([ Probe; Reuse; Reuse; Reuse ], engine.Steps |> List.map (fun step -> step.Action))

        // New data: each node runs, and each output stays in its place.
        File.WriteAllLines(csvPath, [ "symbol,qty"; "AAPL,10"; "MSFT,5"; "AAPL,1"; "NVDA,100" ])
        let third, _ = run ()
        Assert.AreEqual(116.0, third)
        Assert.AreEqual((2, 2, 2), counts ())
        Assert.AreEqual(1.0, tables ())
        Assert.AreEqual(1, Directory.GetFiles(Path.Combine(store.Root, "trades"), "*.parquet").Length)

        // The same rows in a different sequence: the Parquet file changes, the table has the same content, and
        // `total` does not run.
        File.WriteAllLines(csvPath, [ "symbol,qty"; "NVDA,100"; "AAPL,1"; "MSFT,5"; "AAPL,10" ])
        let fourth, _ = run ()
        Assert.AreEqual(116.0, fourth)
        Assert.AreEqual((3, 3, 2), counts ())
