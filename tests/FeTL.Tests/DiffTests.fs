module FeTL.Tests.DiffTests

open System.IO
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support

/// The effect of a plug-in whose answer is data that the pipeline does not make.
type Rate =
    | Rate of currency: string
    interface IEffect<float>

[<TestClass>]
type DiffTests() =

    [<TestMethod>]
    member _.TheDifferencesOfSetsAndOfItemsWithAKey() =
        let sets = Diff.set (set [ 1; 2; 3 ]) (set [ 2; 3; 4 ])
        Assert.AreEqual<Set<int>>(set [ 4 ], sets.Added)
        Assert.AreEqual<Set<int>>(set [ 1 ], sets.Removed)

        // An array as a set: the sequence makes no difference.
        let items = Diff.items [| "a"; "b" |] [| "b"; "a"; "c" |]
        Assert.AreEqual<Set<string>>(set [ "c" ], items.Added)
        Assert.IsTrue items.Removed.IsEmpty

        let rows = Diff.byKey fst [| "a", 1; "b", 2; "c", 3 |] [| "b", 20; "c", 3; "d", 4 |]
        CollectionAssert.AreEqual([| "d", 4 |], rows.New)
        CollectionAssert.AreEqual([| ("b", 2), ("b", 20) |], rows.Changed)
        CollectionAssert.AreEqual([| "a", 1 |], rows.Gone)

    [<TestMethod>]
    member _.ANodeMakesItsOutputFromItsLastOutputAndTheChangeOfAList() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()
        let names = Etl.param<string[]> "names"
        // This sink keeps the version before the current one.
        let listing = Etl.node "listing" names (Sink.fileWithPrevious store json) (etl { return! names })

        let index =
            Etl.node "index" listing (Sink.file store json) (etl {
                let! last = Etl.previous<string[]>
                let! change = Etl.changes Diff.items listing

                match last, change with
                | Some index, Delta delta ->
                    counter.Ran "delta"

                    for name in delta.Added do
                        counter.Ran $"added {name}"

                    return
                        index
                        |> Array.filter (fun name -> not (delta.Removed.Contains(name.ToLowerInvariant())))
                        |> Array.append [| for name in delta.Added -> name.ToUpperInvariant() |]
                        |> Array.sort
                | Some index, Same -> return index
                | _, Whole all ->
                    counter.Ran "whole"
                    return all |> Array.map (fun name -> name.ToUpperInvariant()) |> Array.sort
                | None, _ -> return failwith "With no last output, the change is all of the value."
            })

        let run (force: bool) (value: string list) : string[] =
            let engine = Engine()
            engine.Set(names, Array.ofList value)

            if force then
                engine.Force index

            wait (engine.Run index)

        // The first build has no last output: the change is all of the list.
        CollectionAssert.AreEqual([| "A"; "B" |], run false [ "a"; "b" ])
        Assert.AreEqual(1, counter["whole"])

        // The same list: the code does not run.
        CollectionAssert.AreEqual([| "A"; "B" |], run false [ "a"; "b" ])
        Assert.AreEqual((1, 0), (counter["whole"], counter["delta"]))

        // A new item: the code gets the difference.
        CollectionAssert.AreEqual([| "A"; "B"; "C" |], run false [ "a"; "b"; "c" ])
        Assert.AreEqual((1, 1, 1, 0), (counter["whole"], counter["delta"], counter["added c"], counter["added a"]))

        // An item that is gone.
        CollectionAssert.AreEqual([| "B"; "C" |], run false [ "b"; "c" ])
        Assert.AreEqual((1, 2), (counter["whole"], counter["delta"]))

        // A forced build does not use the last output.
        CollectionAssert.AreEqual([| "B"; "C" |], run true [ "b"; "c" ])
        Assert.AreEqual((2, 2), (counter["whole"], counter["delta"]))

    [<TestMethod>]
    member _.TheChangeOfAFileIsTheSameFileOrANewFile() =
        let store = LocalStore(tempFolder ())
        let text = Etl.param<string> "text"
        let mode = Etl.param<int> "mode"

        let file =
            Etl.file "file" text store "txt" (fun out ->
                etl {
                    let! value = text
                    do! out.WriteFile(fun path -> File.WriteAllText(path, value))
                })

        // The sink of a file keeps only the current version: the hashes say if the file is different.
        let reader =
            Etl.node "reader" (file, mode) (Sink.file store json) (etl {
                let! _ = mode

                match! Etl.changes Diff.none file with
                | Same -> return "same"
                | Delta() -> return "delta"
                | Whole blob -> return "whole " + File.ReadAllText blob.Uri
            })

        let run (value: string) (number: int) : string =
            let engine = Engine()
            engine.Set(text, value)
            engine.Set(mode, number)
            wait (engine.Run reader)

        Assert.AreEqual("whole one", run "one" 1)
        // A different read builds the node, and the file is the same.
        Assert.AreEqual("same", run "one" 2)
        Assert.AreEqual("whole two", run "two" 2)

    [<TestMethod>]
    member _.TheChangeOfASetOfFilesIsTheFilesThatAreNewDifferentOrGone() =
        let store = LocalStore(tempFolder ())
        let pages = Etl.param<(string * string)[]> "pages"

        let site =
            Etl.files "site" pages store (fun out ->
                etl {
                    let! items = pages

                    for name, text in items do
                        do! out.Write(name, (fun stream -> stream.WriteAsync(System.Text.Encoding.UTF8.GetBytes(text: string)).AsTask()))
                })

        let report =
            Etl.node "report" site (Sink.file store json) (etl {
                let names (files: FileEntry[]) = files |> Array.map (fun file -> file.Path) |> String.concat ","

                match! Etl.changes Diff.files site with
                | Same -> return "same"
                | Whole set -> return "whole " + names set.Files
                | Delta delta ->
                    let changed = delta.Changed |> Array.map snd
                    return $"new {names delta.New}; changed {names changed}; gone {names delta.Gone}"
            })

        let run (value: (string * string) list) : string =
            let engine = Engine()
            engine.Set(pages, Array.ofList value)
            wait (engine.Run report)

        Assert.AreEqual("whole a.html,b.html", run [ "a.html", "1"; "b.html", "2" ])
        Assert.AreEqual("new c.html; changed b.html; gone a.html", run [ "b.html", "20"; "c.html", "3" ])
        Assert.AreEqual("new ; changed ; gone c.html", run [ "b.html", "20" ])

    [<TestMethod>]
    member _.TheAnswerOfAReadHandlerIsARead() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()
        let rates = System.Collections.Generic.Dictionary<string, float>()
        rates["EUR"] <- 1.1

        let price =
            Etl.node "price" 100.0 (Sink.file store json) (etl {
                let! (rate: float) = Etl.perform (Rate "EUR")
                counter.Ran "price"
                return 100.0 * rate
            })

        let run () =
            let engine = Engine()
            engine.HandleRead(fun (Rate currency) -> task { return rates[currency] })
            let value = wait (engine.Run price)
            value, (engine.Steps |> List.find (fun step -> step.Node.Name = "price")).Action

        Assert.AreEqual((110.00000000000001, Build), run ())
        // The same answer: the engine stops the code after the answer.
        Assert.AreEqual((110.00000000000001, Reuse), run ())
        Assert.AreEqual(1, counter["price"])

        // A different answer builds the node.
        rates["EUR"] <- 1.2
        Assert.AreEqual((120.0, Build), run ())
        Assert.AreEqual(2, counter["price"])

    [<TestMethod>]
    member _.FileWithPreviousPreservesPreviousVersionOnNoOpAndFailedSave() =
        let store = LocalStore(tempFolder ())
        let trigger = Etl.param<int> "trigger"
        let value = ref [| "a" |]
        let failWrite = ref false

        let codec: Codec<string[]> =
            { Ext = "json"
              Write =
                fun stream items ->
                    if failWrite.Value then
                        raise (System.InvalidOperationException "codec write failed")

                    json.Write stream items
              Read = json.Read }

        let sink = Sink.fileWithPrevious store codec

        let items =
            Etl.node "items" trigger sink (etl {
                let! _ = trigger
                return value.Value
            })

        let run (n: int) =
            let engine = Engine()
            engine.Set(trigger, n)
            wait (engine.Run items)

        // Build v1 = ["a"], then v2 = ["a"; "b"] so previous = ["a"].
        CollectionAssert.AreEqual([| "a" |], run 1)
        value.Value <- [| "a"; "b" |]
        CollectionAssert.AreEqual([| "a"; "b" |], run 2)

        // No-op rebuild with same content ["a"; "b"] must keep previous = ["a"].
        CollectionAssert.AreEqual([| "a"; "b" |], run 3)

        match wait (sink.Previous items.Slot System.Threading.CancellationToken.None) with
        | Some(prev, _) -> CollectionAssert.AreEqual([| "a" |], prev)
        | None -> Assert.Fail "Expected previous version to remain intact after no-op rebuild."

        // Failed save must not corrupt previous either.
        value.Value <- [| "a"; "b"; "c" |]
        failWrite.Value <- true
        let failingEngine = Engine()
        failingEngine.Set(trigger, 4)
        failureOf (fun () -> failingEngine.Run items) |> ignore

        match wait (sink.Previous items.Slot System.Threading.CancellationToken.None) with
        | Some(prev, _) -> CollectionAssert.AreEqual([| "a" |], prev)
        | None -> Assert.Fail "Expected previous version to remain intact after failed save."
