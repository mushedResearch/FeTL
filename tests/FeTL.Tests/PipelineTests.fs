module FeTL.Tests.PipelineTests

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support

/// A small pipeline: a text file of numbers -> prices -> scaled prices.
type Pipeline() =
    let root = tempFolder ()
    let store = LocalStore(Path.Combine(root, "data"))
    let counter = Counter()

    member _.Root = root
    member _.Store = store
    member _.Counter = counter
    member _.Input = Path.Combine(root, "in.txt")
    member p.WriteInput(lines: string list) = File.WriteAllLines(p.Input, lines)

    member p.Raw = Source.fileContent p.Input
    member _.Scale = Etl.param<float> "scale"

    member p.Prices =
        let raw = p.Raw

        Etl.node "prices" raw (Sink.file store floats) (etl {
            let! file = raw
            counter.Ran "prices"
            return File.ReadAllLines file.Path |> Array.filter (fun line -> line.Trim() <> "") |> Array.map float
        })

    member p.Scaled =
        let prices, scale = p.Prices, p.Scale

        Etl.node "scaled" (prices, scale) (Sink.file store floats) (etl {
            let! values = prices
            let! factor = scale
            counter.Ran "scaled"
            return values |> Array.map (fun value -> value * factor)
        })

    /// A run with a new engine.
    member p.Run(scale: float) : float[] * Engine =
        let engine = Engine(log = store)
        engine.Set(p.Scale, scale)
        wait (engine.Run p.Scaled), engine

    member _.DataFiles =
        Directory.GetFiles(store.Root, "*", SearchOption.AllDirectories)
        |> Array.filter (fun path -> not (path.Contains "_fetl") && not (path.EndsWith ".stamp"))
        |> Array.map (fun path -> Path.GetRelativePath(store.Root, path))
        |> Array.sort

[<TestClass>]
type PipelineTests() =

    [<TestMethod>]
    member _.TheSecondRunBuildsNothing() =
        let p = Pipeline()
        p.WriteInput [ "1"; "2"; "3" ]

        let first, engine1 = p.Run 2.0
        CollectionAssert.AreEqual([| 2.0; 4.0; 6.0 |], first)
        Assert.AreEqual(1, p.Counter["prices"])
        Assert.AreEqual(1, p.Counter["scaled"])
        Assert.AreEqual(2, engine1.Steps |> List.filter (fun step -> step.Action = Build) |> List.length)

        let second, engine2 = p.Run 2.0
        CollectionAssert.AreEqual(first, second)
        Assert.AreEqual(1, p.Counter["prices"])
        Assert.AreEqual(1, p.Counter["scaled"])

        Assert.AreEqual<(string * Action) list>(
            [ "file-content", Probe; "prices", Reuse; "scale", Probe; "scaled", Reuse ],
            actions engine2.Steps |> List.sort
        )

    [<TestMethod>]
    member _.AFileNameHasTheNameTheLabelAndTheId() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        // The id is known with no run, and new data does not change it.
        let expected = [| Path.Combine("prices", $"{p.Prices.Id.Short}.f64"); Path.Combine("scaled", $"{p.Scaled.Id.Short}.f64") |]
        p.Run 2.0 |> ignore
        CollectionAssert.AreEqual(expected, p.DataFiles)
        p.WriteInput [ "5" ]
        p.Run 3.0 |> ignore
        CollectionAssert.AreEqual(expected, p.DataFiles)

    [<TestMethod>]
    member _.AnOutputThatDidNotChangeStopsTheWork() =
        let p = Pipeline()
        p.WriteInput [ "1"; "2" ]
        p.Run 2.0 |> ignore

        // The file is different, and the numbers in it are the same.
        p.WriteInput [ "1"; ""; "2" ]
        let values, engine = p.Run 2.0
        CollectionAssert.AreEqual([| 2.0; 4.0 |], values)
        Assert.AreEqual(2, p.Counter["prices"])
        Assert.AreEqual(1, p.Counter["scaled"])

        Assert.AreEqual<(string * Action) list>(
            [ "file-content", Probe; "prices", Build; "scale", Probe; "scaled", Reuse ],
            actions engine.Steps |> List.sort
        )

    [<TestMethod>]
    member _.AnOutputThatIsMissingIsBuiltAgain() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        let engine = Engine()
        engine.Set(p.Scale, 2.0)
        wait (engine.Ensure p.Scaled)
        Assert.AreEqual(2, p.DataFiles.Length)

        // The run builds `prices` again. Its content is the same, thus `scaled` does not run.
        Array.iter File.Delete (Directory.GetFiles(Path.Combine(p.Store.Root, "prices")))
        let second = Engine()
        second.Set(p.Scale, 2.0)
        wait (second.Ensure p.Scaled)
        Assert.AreEqual(2, p.Counter["prices"])
        Assert.AreEqual(1, p.Counter["scaled"])
        Assert.AreEqual(2, p.DataFiles.Length)

    [<TestMethod>]
    member _.ANewParameterBuildsOnlyTheNodesAfterIt() =
        let p = Pipeline()
        p.WriteInput [ "1"; "2" ]
        p.Run 2.0 |> ignore

        let tripled, _ = p.Run 3.0
        CollectionAssert.AreEqual([| 3.0; 6.0 |], tripled)
        Assert.AreEqual(1, p.Counter["prices"])
        Assert.AreEqual(2, p.Counter["scaled"])

        // A parameter of the run is a source: the output of `scaled` has one place, and each new value writes it.
        let doubled, _ = p.Run 2.0
        CollectionAssert.AreEqual([| 2.0; 4.0 |], doubled)
        Assert.AreEqual(3, p.Counter["scaled"])
        Assert.AreEqual(2, p.DataFiles.Length)

    [<TestMethod>]
    member _.AValueInTheArgumentsGivesANewFile() =
        let p = Pipeline()
        p.WriteInput [ "1"; "2" ]
        let counter = Counter()

        let times (factor: float) =
            let prices = p.Prices

            Etl.node "times" (prices, factor) (Sink.file p.Store floats) (etl {
                let! values = prices
                counter.Ran "times"
                return values |> Array.map (fun value -> value * factor)
            })

        CollectionAssert.AreEqual([| 2.0; 4.0 |], wait (Engine().Run(times 2.0)))
        CollectionAssert.AreEqual([| 3.0; 6.0 |], wait (Engine().Run(times 3.0)))
        // The two outputs have different ids: a run with the first value finds its output.
        CollectionAssert.AreEqual([| 2.0; 4.0 |], wait (Engine().Run(times 2.0)))
        Assert.AreEqual(2, counter["times"])
        Assert.AreEqual(3, p.DataFiles.Length)
        Assert.IsTrue(p.DataFiles |> Array.exists (fun path -> path.StartsWith(Path.Combine("times", "2-"))))

    [<TestMethod>]
    member _.AChangeOfASourceBuildsTheNodesAfterIt() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        p.Run 2.0 |> ignore
        p.WriteInput [ "5" ]
        let values, _ = p.Run 2.0
        CollectionAssert.AreEqual([| 10.0 |], values)
        Assert.AreEqual(2, p.Counter["prices"])
        Assert.AreEqual(2, p.Counter["scaled"])

    [<TestMethod>]
    member _.ANewVersionBuildsTheNodeAndTheNodesAfterIt() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        let counter = Counter()

        let total (version: int) =
            let prices = p.Prices |> Etl.version version

            Etl.node "total" prices (Sink.file p.Store Codec.json) (etl {
                let! values = prices
                counter.Ran "total"
                return Array.sum values
            })

        Assert.AreEqual(1.0, wait (Engine().Run(total 1)))
        Assert.AreEqual(1.0, wait (Engine().Run(total 1)))
        Assert.AreEqual(1, counter["total"])
        Assert.AreEqual(1.0, wait (Engine().Run(total 2)))
        Assert.AreEqual(2, p.Counter["prices"])
        Assert.AreEqual(2, counter["total"])

    [<TestMethod>]
    member _.APlanBuildsNothing() =
        let p = Pipeline()
        p.WriteInput [ "1" ]

        let plan () =
            let engine = Engine()
            engine.Set(p.Scale, 2.0)
            actions (wait (engine.Plan p.Scaled)), engine

        let first, engine = plan ()

        Assert.AreEqual<(string * Action) list>(
            [ "file-content", Probe; "prices", Build; "scale", Probe; "scaled", Build ],
            first
        )

        Assert.AreEqual(0, p.Counter["prices"])
        Assert.IsFalse(Directory.Exists p.Store.Root)

        // The same engine then runs the plan.
        wait (engine.Run p.Scaled) |> ignore

        Assert.AreEqual<(string * Action) list>(
            [ "file-content", Probe; "prices", Reuse; "scale", Probe; "scaled", Reuse ],
            fst (plan ())
        )

        // New data: `prices` builds. `scaled` builds only if the content of `prices` changes, and a plan does
        // not know that.
        p.WriteInput [ "5" ]

        Assert.AreEqual<(string * Action) list>(
            [ "file-content", Probe; "prices", Build; "scale", Probe; "scaled", Unknown ],
            fst (plan ())
        )

    [<TestMethod>]
    member _.ANodeThatIsNotInTheArgumentsIsAnError() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        let prices = p.Prices

        let hidden =
            Etl.node "hidden" () (Sink.file p.Store floats) (etl {
                let! values = prices
                return values
            })

        let failure = failureOf (fun () -> Engine().Run hidden)
        Assert.IsInstanceOfType<NodeFailedException> failure |> ignore
        Assert.AreEqual("hidden", (failure :?> NodeFailedException).Node.Name)
        Assert.IsInstanceOfType<InvalidOperationException> failure.InnerException |> ignore
        StringAssert.Contains(failure.Message, "not in its arguments")

    [<TestMethod>]
    member _.AParameterWithNoValueIsAnError() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        let failure = failureOf (fun () -> Engine().Run p.Scaled)
        Assert.AreEqual("scale", (failure :?> NodeFailedException).Node.Name)
        StringAssert.Contains(failure.Message, "Engine.Set")

    [<TestMethod>]
    member _.ANodeThatTwoNodesNeedRunsOneTime() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()

        let numbers =
            Etl.node "numbers" 3 (Sink.file store floats) (etl {
                counter.Ran "numbers"
                return [| 1.0; 2.0; 3.0 |]
            })

        let times (factor: float) =
            Etl.node "times" (numbers, factor) (Sink.file store floats) (etl {
                let! values = numbers
                return values |> Array.map (fun value -> value * factor)
            })

        let parts = [| times 2.0; times 10.0 |]

        let total =
            Etl.calc "total" parts (etl {
                // An array of nodes gives an array of values.
                let! all = parts
                return all |> Array.sumBy Array.sum
            })

        let engine = Engine()
        Assert.AreEqual(72.0, wait (engine.Run total))
        Assert.AreEqual(1, counter["numbers"])
        Assert.AreEqual<Action list>([ Build; Build; Build; Compute ], engine.Steps |> List.map (fun step -> step.Action))

        // `total` has no sink: its code runs in each run, from the outputs of the store.
        let again = Engine()
        Assert.AreEqual(72.0, wait (again.Run total))
        Assert.AreEqual(1, counter["numbers"])
        Assert.AreEqual<Action list>([ Reuse; Reuse; Reuse; Compute ], again.Steps |> List.map (fun step -> step.Action) |> List.sort)

    [<TestMethod>]
    member _.NodesWithNoCommonNodeRunAtTheSameTime() =
        let store = LocalStore(tempFolder ())
        use together = new Barrier(2)

        let waits (name: string) =
            Etl.node name () (Sink.file store Codec.json) (etl { return together.SignalAndWait(TimeSpan.FromSeconds 20.0) })

        let parts = [| waits "left"; waits "right" |]

        let both =
            Etl.calc "both" parts (etl {
                let! results = parts
                return Array.forall id results
            })

        // Each node waits for the other node: the result is true only if the two nodes run at the same time.
        Assert.IsTrue(wait (Engine().Run both))

    [<TestMethod>]
    member _.MaxParallelLimitsTheCodeThatRunsAtTheSameTime() =
        let store = LocalStore(tempFolder ())
        let running = ref 0
        let most = ref 0

        let work (index: int) =
            Etl.node "work" index (Sink.file store Codec.json) (etl {
                let now = Interlocked.Increment running
                lock most (fun () -> most.Value <- max most.Value now)
                Thread.Sleep 20
                Interlocked.Decrement running |> ignore
                return index
            })

        let parts = Array.init 12 work

        let all =
            Etl.calc "all" parts (etl {
                let! results = parts
                return Array.sum results
            })

        Assert.AreEqual(66, wait (Engine(maxParallel = 2).Run all))
        Assert.IsTrue(most.Value <= 2, $"{most.Value} nodes ran at the same time.")

    [<TestMethod>]
    member _.AFailureNamesItsNodeAndKeepsNoOutput() =
        let p = Pipeline()
        p.WriteInput [ "1"; "not a number" ]
        let failure = failureOf (fun () -> let engine = Engine() in engine.Set(p.Scale, 2.0); engine.Run p.Scaled)
        Assert.AreEqual("prices", (failure :?> NodeFailedException).Node.Name)
        Assert.IsInstanceOfType<FormatException> failure.InnerException |> ignore
        Assert.AreEqual(0, p.Counter["scaled"])
        Assert.IsFalse(Directory.Exists p.Store.Root)

        p.WriteInput [ "1"; "4" ]
        let values, _ = p.Run 2.0
        CollectionAssert.AreEqual([| 2.0; 8.0 |], values)

    [<TestMethod>]
    member _.TheCodeOfANodeCanCatchTheFailureOfANodeThatItNeeds() =
        let store = LocalStore(tempFolder ())
        let closed = ref false

        let broken: Node<int> = Etl.calc "broken" () (etl { return failwith "no data" })

        let careful =
            Etl.calc "careful" broken (etl {
                try
                    try
                        let! value = broken
                        return value
                    with :? NodeFailedException as failure ->
                        return if failure.Node.Name = "broken" then -1 else -2
                finally
                    closed.Value <- true
            })

        Assert.AreEqual(-1, wait (Engine().Run careful))
        Assert.IsTrue closed.Value

    [<TestMethod>]
    member _.TheCodeOfANodeCanWaitForTasks() =
        let p = Pipeline()
        p.WriteInput [ "7" ]
        let raw = p.Raw

        let text =
            Etl.calc "text" raw (etl {
                let! file = raw
                do! Task.Delay 1
                let! content = File.ReadAllTextAsync file.Path
                let! length = etl { return content.Trim().Length }
                return content.Trim(), length
            })

        Assert.AreEqual(("7", 1), wait (Engine().Run text))

    [<TestMethod>]
    member _.TheLogSaysWhatAnOutputIsMadeFrom() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        let _, engine = p.Run 2.0
        let step = engine.Steps |> List.find (fun step -> step.Node.Name = "scaled")
        let path = Path.Combine(p.Store.Root, "_fetl", "scaled", $"{step.Node.Id.Short}.json")
        use log = Text.Json.JsonDocument.Parse(File.ReadAllText path)
        Assert.AreEqual(step.Node.Id.Value, log.RootElement.GetProperty("id").GetString())
        Assert.AreEqual(step.Content.Value.Value, log.RootElement.GetProperty("content").GetString())

        let deps =
            log.RootElement.GetProperty("deps").EnumerateArray()
            |> Seq.map (fun dep -> dep.GetProperty("name").GetString())
            |> List.ofSeq

        Assert.AreEqual<string list>([ "prices"; "scale" ], deps)
        // The value of a source is in the log: it says which parameter the output is for.
        Assert.AreEqual("f64:1:2", log.RootElement.GetProperty("deps").[1].GetProperty("value").GetString())

    [<TestMethod>]
    member _.TheGraphIsAMermaidFlowchart() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        let engine = Engine()
        engine.Set(p.Scale, 2.0)
        let plan = wait (engine.Plan p.Scaled)
        let chart = Graph.mermaid [ p.Scaled ] plan
        let lines = chart.Split('\n', StringSplitOptions.RemoveEmptyEntries) |> Array.map (fun line -> line.Trim())

        Assert.AreEqual<string list>(
            [ "flowchart LR"
              "n0([\"file-content<br/>" + p.Raw.Label + "<br/>(probe)\"])"
              "n1[\"prices<br/>(build)\"]"
              "n2([\"scale<br/>(probe)\"])"
              "n3[\"scaled<br/>(build)\"]"
              "n0 --> n1"
              "n1 --> n3"
              "n2 --> n3" ],
            List.ofArray lines
        )

    [<TestMethod>]
    member _.ASourceCanOnlyNeedSources() =
        let p = Pipeline()

        Assert.ThrowsExactly<ArgumentException>(fun () -> Etl.source "listing" p.Prices (etl { return 0 }) |> ignore)
        |> ignore

        Assert.ThrowsExactly<ArgumentException>(fun () -> Etl.calc "bad name!" () (etl { return 0 }) |> ignore)
        |> ignore
