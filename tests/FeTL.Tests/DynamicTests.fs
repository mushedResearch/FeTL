module FeTL.Tests.DynamicTests

open System
open System.Collections.Concurrent
open System.IO
open System.Threading.Tasks
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support

/// A list that is known only at run time, and one stored node for each of its items.
type Items() =
    let store = LocalStore(tempFolder ())
    let counter = Counter()

    member _.Store = store
    member _.Counter = counter
    member _.List = Etl.param<string[]> "items"

    member _.Length(item: string) =
        Etl.node "length" item (Sink.file store json) (etl {
            counter.Ran item
            return item.Length
        })

    member p.Lengths = Etl.forEach "lengths" p.List p.Length

    /// A stored node that makes the nodes of the items in its code. No node is in its arguments.
    member p.Total =
        Etl.node "total" () (Sink.file store json) (etl {
            let! items = p.List
            counter.Ran "before the last read"
            let! lengths = Array.map p.Length items
            counter.Ran "total"
            return Array.sum lengths
        })

    /// A run with a new engine.
    member p.Run(items: string list) : int[] * Engine =
        let engine = Engine()
        engine.Set(p.List, Array.ofList items)
        wait (engine.Run p.Lengths), engine

    member p.RunTotal(items: string list) : int * Engine =
        let engine = Engine()
        engine.Set(p.List, Array.ofList items)
        wait (engine.Run p.Total), engine

    member p.Plan(root: Node, items: string list) : Step list =
        let engine = Engine()
        engine.Set(p.List, Array.ofList items)
        wait (engine.Plan root)

let private built (engine: Engine) : string list =
    engine.Steps
    |> List.filter (fun step -> step.Action = Build)
    |> List.map (fun step -> if step.Node.Label = "" then step.Node.Name else step.Node.Label)
    |> List.sort

/// True when the work ends in 20 seconds, with a result or with a failure.
let private ends (work: Task) : bool =
    obj.ReferenceEquals(Task.WhenAny(work, Task.Delay(TimeSpan.FromSeconds 20.0)).Result, work)

/// A tree that the pipeline does not make: each entry has a weight and the names of the entries below it.
type Tree() =
    let store = LocalStore(tempFolder ())
    let counter = Counter()
    let entries = ConcurrentDictionary<string, int * string[]>()

    member _.Counter = counter
    member _.Set(name: string, weight: int, below: string list) = entries[name] <- (weight, Array.ofList below)

    member _.Entry(name: string) : Node<int * string[]> = Etl.source "entry" name (etl { return entries[name] })

    /// The weight of an entry and of each entry below it. The code makes the node of each entry below.
    member tree.Weight(name: string) : Node<int> =
        Etl.node "weight" name (Sink.file store json) (etl {
            let! (weight, below) = tree.Entry name
            let! weights = Array.map tree.Weight below
            counter.Ran name
            return weight + Array.sum weights
        })

[<TestClass>]
type DynamicTests() =

    [<TestMethod>]
    member _.ASecondRunBuildsNothing() =
        let p = Items()
        let values, first = p.Run [ "a"; "bb"; "ccc" ]
        CollectionAssert.AreEqual([| 1; 2; 3 |], values)
        Assert.AreEqual<string list>([ "a"; "bb"; "ccc" ], built first)

        let again, second = p.Run [ "a"; "bb"; "ccc" ]
        CollectionAssert.AreEqual([| 1; 2; 3 |], again)
        Assert.AreEqual<string list>([], built second)
        Assert.AreEqual(1, p.Counter["a"])

        // The step of the node says which nodes its code read outside its arguments.
        let step = second.Steps |> List.find (fun step -> step.Node.Name = "lengths")
        Assert.AreEqual(Compute, step.Action)
        Assert.AreEqual<string list>([ "a"; "bb"; "ccc" ], step.Reads |> List.map (fun node -> node.Label))

    [<TestMethod>]
    member _.ANewItemBuildsOnlyItsNode() =
        let p = Items()
        p.Run [ "a"; "bb" ] |> ignore
        let values, engine = p.Run [ "a"; "bb"; "dddd" ]
        CollectionAssert.AreEqual([| 1; 2; 4 |], values)
        Assert.AreEqual<string list>([ "dddd" ], built engine)
        Assert.AreEqual(1, p.Counter["a"])
        Assert.AreEqual(1, p.Counter["dddd"])

    [<TestMethod>]
    member _.TheEngineStopsTheCodeAtItsLastReadWhenNoReadIsDifferent() =
        let p = Items()
        Assert.AreEqual(3, fst (p.RunTotal [ "a"; "bb" ]))
        Assert.AreEqual(1, p.Counter["total"])

        // The code runs to its last read, and not after it.
        let again, engine = p.RunTotal [ "a"; "bb" ]
        Assert.AreEqual(3, again)
        Assert.AreEqual(2, p.Counter["before the last read"])
        Assert.AreEqual(1, p.Counter["total"])
        Assert.AreEqual<string list>([], built engine)
        Assert.AreEqual(Reuse, (engine.Steps |> List.find (fun step -> step.Node.Name = "total")).Action)

        // A new item: its node builds, and the code runs to its end.
        let more, changed = p.RunTotal [ "a"; "bb"; "ccc" ]
        Assert.AreEqual(6, more)
        Assert.AreEqual<string list>([ "ccc"; "total" ], built changed)
        Assert.AreEqual(2, p.Counter["total"])
        Assert.AreEqual(1, p.Counter["a"])

    [<TestMethod>]
    member _.TheCodeThatTheEngineStopsRunsItsFinally() =
        let store = LocalStore(tempFolder ())
        let closed = ref 0
        let after = ref 0
        let number = Etl.calc "number" () (etl { return 7 })

        let careful =
            Etl.node "careful" () (Sink.file store json) (etl {
                try
                    let! value = number
                    after.Value <- after.Value + 1
                    return value
                finally
                    closed.Value <- closed.Value + 1
            })

        Assert.AreEqual(7, wait (Engine().Run careful))
        Assert.AreEqual(7, wait (Engine().Run careful))
        Assert.AreEqual(2, closed.Value)
        Assert.AreEqual(1, after.Value)

    [<TestMethod>]
    member _.CodeThatCatchesTheStopOfTheEngineDoesNotChangeTheOutput() =
        let store = LocalStore(tempFolder ())
        let number = Etl.calc "number" () (etl { return 7 })

        // This code catches each failure. In the second run, the engine stops it at its read.
        let greedy =
            Etl.node "greedy" () (Sink.file store json) (etl {
                try
                    let! value = number
                    return value
                with _ ->
                    return -1
            })

        Assert.AreEqual(7, wait (Engine().Run greedy))
        Assert.AreEqual(7, wait (Engine().Run greedy))

    [<TestMethod>]
    member _.CodeThatWritesBeforeItsLastReadBuildsInEachRun() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()
        let number = Etl.calc "number" () (etl { return 7 })

        let early =
            Etl.file "early" () store "txt" (fun out ->
                etl {
                    do! out.WriteFile(fun path -> File.WriteAllText(path, "text"))
                    let! value = number
                    counter.Ran "early"
                    return ignore value
                })

        let run () =
            let engine = Engine()
            wait (engine.Run early) |> ignore
            (engine.Steps |> List.find (fun step -> step.Node.Name = "early")).Action

        Assert.AreEqual(Build, run ())
        // The stamp is not valid after the first write, thus the engine cannot stop the code.
        Assert.AreEqual(Build, run ())
        Assert.AreEqual(2, counter["early"])
        // A plan writes nothing: it stops the code at the write.
        Assert.AreEqual<(string * Action) list>([ "early", Build ], actions (wait (Engine().Plan early)))
        Assert.AreEqual(2, counter["early"])

    [<TestMethod>]
    member _.ARecursionOfNodesCanBeDeep() =
        // The code of a level makes the node of the level before it, and reads it.
        let rec level (index: int) : Node<int> =
            Etl.calc "level" index (etl {
                if index = 0 then
                    return 0
                else
                    let! value = level (index - 1)
                    return value + 1
            })

        Assert.AreEqual(30000, wait (Engine().Run(level 30000)))

    [<TestMethod>]
    member _.AChangeBuildsOnlyTheNodesFromItToTheRoot() =
        let tree = Tree()
        tree.Set("root", 1, [ "left"; "right" ])
        tree.Set("left", 10, [ "leaf" ])
        tree.Set("right", 100, [])
        tree.Set("leaf", 1000, [])
        let run () = wait (Engine().Run(tree.Weight "root"))
        let counts () = [ "root"; "left"; "right"; "leaf" ] |> List.map (fun name -> tree.Counter[name])

        Assert.AreEqual(1111, run ())
        Assert.AreEqual(1111, run ())
        Assert.AreEqual<int list>([ 1; 1; 1; 1 ], counts ())

        // A new weight of the leaf: `right` does not run.
        tree.Set("leaf", 2000, [])
        Assert.AreEqual(2111, run ())
        Assert.AreEqual<int list>([ 2; 2; 1; 2 ], counts ())

        // The leaf goes below `right`: the leaf does not run, and each node that reads a different entry runs.
        tree.Set("left", 10, [])
        tree.Set("right", 100, [ "leaf" ])
        Assert.AreEqual(2111, run ())
        Assert.AreEqual<int list>([ 3; 3; 2; 2 ], counts ())

    [<TestMethod>]
    member _.ACycleOfNodesIsAnError() =
        let rec first () : Node<int> =
            Etl.calc "first" () (etl {
                let! value = second ()
                return value + 1
            })

        and second () : Node<int> =
            Etl.calc "second" () (etl {
                let! value = first ()
                return value + 1
            })

        let run = Engine().Run(first ())
        Assert.IsTrue(ends run, "The run did not end.")
        let failure = failureOf (fun () -> run)
        Assert.IsInstanceOfType<NodeFailedException>(failure) |> ignore
        Assert.IsInstanceOfType<InvalidOperationException>(failure.InnerException) |> ignore
        StringAssert.Contains(failure.Message, "'first'")
        StringAssert.Contains(failure.Message, "'second'")

        // A node that reads itself.
        let rec self () : Node<int> = Etl.calc "self" () (etl { return! self () })
        StringAssert.Contains((failureOf (fun () -> Engine().Run(self ()))).Message, "'self'")

    [<TestMethod>]
    member _.ACycleOfNodesThatRunAtTheSameTimeIsAnError() =
        // The two nodes start at the same time. Each one then needs the other one.
        let rec left () : Node<int> =
            Etl.calc "left" () (etl {
                do! Task.Delay 50
                let! value = right ()
                return value + 1
            })

        and right () : Node<int> =
            Etl.calc "right" () (etl {
                do! Task.Delay 50
                let! value = left ()
                return value + 1
            })

        let both =
            Etl.calc "both" () (etl {
                let! values = [| left (); right () |]
                return Array.sum values
            })

        let run = Engine().Run both
        Assert.IsTrue(ends run, "The run did not end.")
        StringAssert.Contains((failureOf (fun () -> run)).Message, "The run would not end")

    [<TestMethod>]
    member _.APlanStopsAtANodeWhoseReadsAreNotKnown() =
        let p = Items()
        let listing = Etl.node "listing" p.List (Sink.file p.Store json) (etl { return! p.List })
        let lengths = Etl.forEach "lengths" listing p.Length

        Assert.AreEqual<(string * Action) list>(
            [ "items", Probe; "listing", Build; "lengths", Compute ],
            actions (p.Plan(lengths, [ "a"; "bb" ]))
        )

        Assert.AreEqual(0, p.Counter["a"])

    [<TestMethod>]
    member _.APlanRunsTheCodeOfANodeToItsReads() =
        let p = Items()
        p.Run [ "a"; "bb" ] |> ignore
        let plan = p.Plan(p.Lengths, [ "a"; "bb"; "ccc" ])

        Assert.AreEqual<(string * Action) list>(
            [ "items", Probe; "length", Reuse; "length", Reuse; "length", Build; "lengths", Compute ],
            actions plan
        )

        Assert.AreEqual(None, (List.last plan).Content)
        // The plan builds nothing.
        Assert.AreEqual(0, p.Counter["ccc"])

        // With each item current, the plan knows the content of the node.
        let current = p.Plan(p.Lengths, [ "a"; "bb" ])
        Assert.IsTrue((List.last current).Content.IsSome)

    [<TestMethod>]
    member _.APlanOfAStoredNodeComparesTheReadsOfItsCode() =
        let p = Items()
        p.RunTotal [ "a"; "bb" ] |> ignore
        Assert.AreEqual(1, p.Counter["total"])

        Assert.AreEqual<(string * Action) list>(
            [ "items", Probe; "length", Reuse; "length", Reuse; "total", Reuse ],
            actions (p.Plan(p.Total, [ "a"; "bb" ]))
        )

        // A new item: the plan stops the code at the read that is different.
        Assert.AreEqual<(string * Action) list>(
            [ "items", Probe; "total", Build ],
            actions (p.Plan(p.Total, [ "a"; "bb"; "ccc" ]))
        )

        Assert.AreEqual(1, p.Counter["total"])
        Assert.AreEqual(0, p.Counter["ccc"])

    [<TestMethod>]
    member _.AForEachDoesAFanInWithNoSplitterNode() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()
        let candidates = Etl.param<(string * float[])[]> "candidates"
        let score (symbol: string) (found: float[]) = symbol, Array.sum found

        let perSymbol =
            Etl.forEach "per-symbol" candidates (fun (symbol, found) ->
                Etl.node "symbol" (symbol, found) (Sink.file store json) (etl {
                    counter.Ran symbol
                    return score symbol found
                }))

        let run (value: (string * float[])[]) =
            let engine = Engine()
            engine.Set(candidates, value)
            wait (engine.Ensure perSymbol)
            built engine

        let first = [| "AAPL", [| 1.0; 2.0 |]; "MSFT", [| 3.0 |] |]
        Assert.AreEqual(2, (run first).Length)
        Assert.AreEqual<string list>([], run first)
        Assert.AreEqual(1, (run [| "AAPL", [| 1.0; 2.0 |]; "MSFT", [| 3.0; 4.0 |] |]).Length)
        Assert.AreEqual(1, counter["AAPL"])
        Assert.AreEqual(2, counter["MSFT"])

    [<TestMethod>]
    member _.TheGraphShowsTheNodesThatTheCodeRead() =
        let p = Items()
        let _, engine = p.Run [ "a" ]
        let chart = Graph.mermaid [ p.Lengths ] engine.Steps

        StringAssert.Contains(chart, "(\"lengths<br/>(compute)\")")
        StringAssert.Contains(chart, "-.->")
        StringAssert.Contains(chart, "length<br/>a<br/>(build)")
        // With no steps, the graph has the node and its arguments only.
        Assert.IsFalse((Graph.mermaid [ p.Lengths ] []).Contains "length<br/>a")

    [<TestMethod>]
    member _.CatchingOperationCanceledOrAllDoesNotSwallowReuseCutoff() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()
        let key = Etl.param<string> "key"

        let leaf =
            Etl.node "leaf" "a" (Sink.file store json) (etl { return 42 })

        let guarded =
            Etl.node "guarded" key (Sink.file store json) (etl {
                let! _ = key

                try
                    let! v = leaf
                    counter.Ran "after-read"
                    return v + 1
                with
                | :? OperationCanceledException ->
                    counter.Ran "caught-cancel"
                    return -1
                | _ ->
                    counter.Ran "caught-other"
                    return -2
            })

        let run () =
            let engine = Engine()
            engine.Set(key, "k")
            let value = wait (engine.Run guarded)
            value, (engine.Steps |> List.find (fun s -> s.Node.Name = "guarded")).Action

        Assert.AreEqual((43, Build), run ())
        Assert.AreEqual((43, Reuse), run ())
        Assert.AreEqual(1, counter["after-read"])
        Assert.AreEqual(0, counter["caught-cancel"])
        Assert.AreEqual(0, counter["caught-other"])

    [<TestMethod>]
    member _.CaughtDynamicReadFailureIsRecordedAndInvalidatesOnRecovery() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()
        let mode = ref "fail-1"

        let flaky =
            Etl.calc "flaky" () (etl {
                match mode.Value with
                | "fail-1" -> return failwith "first failure"
                | "fail-2" -> return failwith "second failure"
                | _ -> return 100
            })

        let consumer =
            Etl.node "consumer" () (Sink.file store json) (etl {
                try
                    let! v = flaky
                    counter.Ran "ok"
                    return v
                with _ ->
                    counter.Ran "fallback"
                    return -1
            })

        let run () =
            let engine = Engine()
            let value = wait (engine.Run consumer)
            value, (engine.Steps |> List.find (fun s -> s.Node.Name = "consumer")).Action

        // First run: flaky fails -> caught -> fallback saved with failure in trace.
        Assert.AreEqual((-1, Build), run ())
        Assert.AreEqual(1, counter["fallback"])

        // Same failure again -> trace matches -> Reuse without re-running fallback.
        Assert.AreEqual((-1, Reuse), run ())
        Assert.AreEqual(1, counter["fallback"])

        // Different failure message -> trace diverges -> rebuilds.
        mode.Value <- "fail-2"
        Assert.AreEqual((-1, Build), run ())
        Assert.AreEqual(2, counter["fallback"])

        // Dependency recovers -> trace diverges -> rebuilds with real value.
        mode.Value <- "ok"
        Assert.AreEqual((100, Build), run ())
        Assert.AreEqual(1, counter["ok"])

        // Stable recovery -> Reuse.
        Assert.AreEqual((100, Reuse), run ())
        Assert.AreEqual(1, counter["ok"])

    [<TestMethod>]
    member _.ConcurrentCycleDetectionDoesNotDeadlock() =
        let mutable aRef: Node<int> option = None
        let mutable bRef: Node<int> option = None
        let arrived = ref 0
        let bothStarted = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)

        let waitBoth () =
            if System.Threading.Interlocked.Increment arrived = 2 then
                bothStarted.TrySetResult() |> ignore

            bothStarted.Task

        let a =
            Etl.calc "cycle-a" () (etl {
                do! waitBoth ()
                return! bRef.Value
            })

        let b =
            Etl.calc "cycle-b" () (etl {
                do! waitBoth ()
                return! aRef.Value
            })

        aRef <- Some a
        bRef <- Some b

        let root = Etl.calc "cycle-root" () (etl { return! [| a; b |] })
        let runTask = Engine(maxParallel = 4).Run root
        let completed = Task.WhenAny(runTask, Task.Delay(TimeSpan.FromSeconds 10.0)).GetAwaiter().GetResult()
        Assert.AreSame(runTask :> Task, completed, "Concurrent cycle deadlocked.")
        let failure = failureOf (fun () -> runTask)
        StringAssert.Contains(failure.Message, "would not end")

    [<TestMethod>]
    member _.PlanDoesNotExecuteAsyncAwaitScratchWorkspaceOrUntrackedHandlers() =
        let store = LocalStore(tempFolder ())
        let workDir = tempFolder ()
        let sideEffects = Counter()
        let gate = Etl.param<int> "gate"
        let probe = Etl.param<int> "probe"

        let effect =
            { new obj() with
                override _.ToString() = "ping"
              interface IEffect<int> }

        let replayingBeforeSecondRead (name: string) (sideEffect: Etl<unit>) =
            Etl.node name () (Sink.file store json) (etl {
                let! _ = gate
                do! sideEffect
                let! p = probe
                return p
            })

        let rAsync =
            replayingBeforeSecondRead "r-async" (etl {
                do! async { sideEffects.Ran "r-async" }
            })

        let rDelay =
            replayingBeforeSecondRead "r-delay" (etl {
                let! _ = gate
                do! Task.Delay 1
            })

        let rScratch =
            replayingBeforeSecondRead "r-scratch" (etl {
                let! _ = Etl.scratch
                sideEffects.Ran "r-scratch"
            })

        let rWorkspace =
            replayingBeforeSecondRead "r-workspace" (etl {
                let! _ = Etl.workspace
                sideEffects.Ran "r-workspace"
            })

        let rHandle =
            replayingBeforeSecondRead "r-handle" (etl {
                let! _ = Etl.perform effect
                return ()
            })

        // Build all nodes once so their stamps exist and replay reaches the side effect before `probe`.
        let build = Engine(workFolder = workDir)
        build.Set(gate, 1)
        build.Set(probe, 2)

        build.Handle<IEffect<int>, int>(fun _ ->
            sideEffects.Ran "r-handle"
            Task.FromResult 1)

        wait (build.Ensure rAsync)
        wait (build.Ensure rDelay)
        wait (build.Ensure rScratch)
        wait (build.Ensure rWorkspace)
        wait (build.Ensure rHandle)

        // Remove scratch root to verify Plan does not recreate it.
        let scratchRoot = Path.Combine(workDir, "scratch")
        if Directory.Exists scratchRoot then Directory.Delete(scratchRoot, true)

        let plan = Engine(workFolder = workDir)
        plan.Set(gate, 1)
        plan.Set(probe, 2)

        plan.Handle<IEffect<int>, int>(fun _ ->
            sideEffects.Ran "r-handle"
            Task.FromResult 1)

        for target in [ rAsync :> Node; rDelay :> Node; rScratch :> Node; rWorkspace :> Node; rHandle :> Node ] do
            let steps = wait (plan.Plan target)
            Assert.AreEqual(Unknown, (List.last steps).Action)

        Assert.AreEqual(1, sideEffects["r-async"])
        Assert.AreEqual(1, sideEffects["r-scratch"])
        Assert.AreEqual(1, sideEffects["r-workspace"])
        Assert.AreEqual(1, sideEffects["r-handle"])
        Assert.IsFalse(Directory.Exists scratchRoot)
