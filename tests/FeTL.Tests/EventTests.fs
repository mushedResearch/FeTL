module FeTL.Tests.EventTests

open System
open System.IO
open System.Text.RegularExpressions
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support
open FeTL.Tests.PipelineTests
open FeTL.Tests.DynamicTests

/// The events of the nodes with a name, as short texts: `start`, `fail`, or the action with what the code did.
let private kinds (engine: Engine) (name: string) : string list =
    engine.Events
    |> List.filter (fun event -> event.Node.Name = name)
    |> List.map (fun event ->
        match event.Kind with
        | Started -> "start"
        | Ended step -> $"{step.Action} {step.Ran}"
        | Failed _ -> "fail")

/// The text of the last event of a node.
let private lastText (engine: Engine) (name: string) : string =
    (engine.Events |> List.findBack (fun event -> event.Node.Name = name)).Text

let private stepOf (steps: Step list) (name: string) : Step = steps |> List.find (fun step -> step.Node.Name = name)

[<TestClass>]
type EventTests() =

    [<TestMethod>]
    member _.TheEventsSayIfTheCodeOfANodeRanAndWhy() =
        let p = Pipeline()
        p.WriteInput [ "1"; "2" ]
        let before = DateTime.UtcNow

        // The first run: the code of each node starts, and runs to its end.
        let _, first = p.Run 2.0
        Assert.AreEqual<string list>([ "start"; "Build ToEnd" ], kinds first "scaled")
        Assert.AreEqual("the sink has no complete output", (stepOf first.Steps "scaled").Why)

        for event in first.Events do
            Assert.AreEqual(DateTimeKind.Utc, event.Time.Kind)
            Assert.IsTrue(event.Time >= before && event.Time <= DateTime.UtcNow)

        // The second run: the code of a stored node does not start. A source runs in each run.
        let _, second = p.Run 2.0
        Assert.AreEqual<string list>([ "Reuse NotStarted" ], kinds second "scaled")
        Assert.AreEqual<string list>([ "Reuse NotStarted" ], kinds second "prices")
        Assert.AreEqual<string list>([ "start"; "Probe ToEnd" ], kinds second "scale")
        Assert.AreEqual("", (stepOf second.Steps "scaled").Why)
        Assert.AreEqual("reuse scaled: the code did not start", lastText second "scaled")

        // A new value of the parameter: the step says why the node builds.
        let _, third = p.Run 3.0
        Assert.AreEqual<string list>([ "Reuse NotStarted" ], kinds third "prices")
        Assert.AreEqual<string list>([ "start"; "Build ToEnd" ], kinds third "scaled")
        Assert.AreEqual("the content of 'scale' is different", (stepOf third.Steps "scaled").Why)

    [<TestMethod>]
    member _.AnEventIsALineForALog() =
        let p = Pipeline()
        p.WriteInput [ "1"; "2" ]
        p.Run 2.0 |> ignore
        let _, engine = p.Run 3.0
        let events = engine.Events |> List.filter (fun event -> event.Node.Name = "scaled")
        Assert.AreEqual("start scaled", events[0].Text)

        let line = string events[1]
        let pattern = @"^\d\d:\d\d:\d\d\.\d\d\d build scaled: ran \d+\.\d\d\d s(, waited \d+\.\d\d\d s)?, because the content of 'scale' is different$"
        Assert.IsTrue(Regex.IsMatch(line, pattern), line)

    [<TestMethod>]
    member _.AHandlerGetsEachEventInTheSequenceOfTheEvents() =
        let p = Items()
        let engine = Engine()
        let lines = Collections.Generic.List<string>()
        let count = ref 0
        // The engine calls the handlers for one event at a time: the list needs no lock.
        engine.OnEvent(fun event -> lines.Add(string event))
        engine.OnEvent(fun _ -> count.Value <- count.Value + 1)
        engine.Set(p.List, [| "a"; "bb"; "ccc"; "dddd"; "eeeee" |])
        // The nodes of the items run at the same time.
        wait (engine.Run p.Lengths) |> ignore

        let events = engine.Events
        Assert.AreEqual<string list>(events |> List.map string, List.ofSeq lines)
        Assert.AreEqual(events.Length, count.Value)
        Assert.IsTrue(events |> List.exists (fun event -> event.Node.Label = "ccc" && event.Kind = Started))
        // The times do not go back.
        let times = events |> List.map (fun event -> event.Time)
        Assert.AreEqual<DateTime list>(List.sort times, times)

    [<TestMethod>]
    member _.TheFailureOfAHandlerDoesNotStopTheRun() =
        let p = Pipeline()
        p.WriteInput [ "1"; "2" ]
        let engine = Engine()
        let seen = ref 0
        engine.OnEvent(fun _ -> failwith "The logger failed.")
        engine.OnEvent(fun _ -> seen.Value <- seen.Value + 1)
        engine.Set(p.Scale, 2.0)
        CollectionAssert.AreEqual([| 2.0; 4.0 |], wait (engine.Run p.Scaled))
        Assert.AreEqual(engine.Events.Length, seen.Value)
        Assert.AreEqual(2, engine.Steps |> List.filter (fun step -> step.Action = Build) |> List.length)

    [<TestMethod>]
    member _.AForcedBuildSaysWhy() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        p.Run 2.0 |> ignore
        let engine = Engine()
        engine.Set(p.Scale, 2.0)
        engine.Force p.Prices
        wait (engine.Run p.Scaled) |> ignore
        Assert.AreEqual("the node is forced", (stepOf engine.Steps "prices").Why)
        // The forced build gave the same content.
        Assert.AreEqual<string list>([ "Reuse NotStarted" ], kinds engine "scaled")

    [<TestMethod>]
    member _.TheEventsSayThatTheEngineStoppedTheCodeAtItsLastRead() =
        let p = Items()
        p.RunTotal [ "a"; "bb" ] |> ignore

        let _, again = p.RunTotal [ "a"; "bb" ]
        Assert.AreEqual<string list>([ "start"; "Reuse Stopped" ], kinds again "total")
        StringAssert.StartsWith(lastText again "total", "reuse total: the engine stopped the code after ")

        // A new item: the first read of the code is different.
        let _, changed = p.RunTotal [ "a"; "bb"; "ccc" ]
        Assert.AreEqual<string list>([ "start"; "Build ToEnd" ], kinds changed "total")
        Assert.AreEqual("the content of 'items' is different", (stepOf changed.Steps "total").Why)

    [<TestMethod>]
    member _.AFailureIsAnEventOfTheNodeAndOfEachNodeThatReadsIt() =
        let store = LocalStore(tempFolder ())
        let broken = Etl.node "broken" () (Sink.file store json) (etl { return (failwith "boom": int) })

        let after =
            Etl.node "after" broken (Sink.file store json) (etl {
                let! value = broken
                return value + 1
            })

        let engine = Engine()
        failureOf (fun () -> engine.Run after) |> ignore
        Assert.AreEqual<string list>([ "start"; "fail" ], kinds engine "broken")
        Assert.AreEqual("fail broken: boom", lastText engine "broken")
        // The code of `after` did not start.
        Assert.AreEqual<string list>([ "fail" ], kinds engine "after")
        Assert.AreEqual("fail after: The node 'broken' failed: boom", lastText engine "after")
        // A node that failed has no step.
        Assert.AreEqual<Step list>([], engine.Steps)

    [<TestMethod>]
    member _.APlanSaysWhyANodeBuildsAndHasOnlyTheEventsOfTheSources() =
        let p = Pipeline()
        p.WriteInput [ "1" ]

        let plan () : Step list * Engine =
            let engine = Engine()
            engine.Set(p.Scale, 2.0)
            wait (engine.Plan p.Scaled), engine

        let steps, engine = plan ()
        let prices = stepOf steps "prices"
        Assert.AreEqual((Build, NotStarted, "the sink has no complete output"), (prices.Action, prices.Ran, prices.Why))
        Assert.IsTrue(engine.Events |> List.forall (fun event -> event.Node.IsSource))
        Assert.IsFalse engine.Events.IsEmpty

        // After a run and a change of the file: `prices` builds, and the plan does not know the action of `scaled`.
        p.Run 2.0 |> ignore
        p.WriteInput [ "5" ]
        let steps, _ = plan ()
        StringAssert.EndsWith((stepOf steps "prices").Why, "is different")
        let scaled = stepOf steps "scaled"
        Assert.AreEqual((Unknown, "the content of 'prices' is not known before a run"), (scaled.Action, scaled.Why))

    [<TestMethod>]
    member _.TheLogOfABuildSaysWhyTheNodeBuilt() =
        let p = Pipeline()
        p.WriteInput [ "1" ]
        p.Run 2.0 |> ignore
        let _, engine = p.Run 3.0
        let step = stepOf engine.Steps "scaled"
        let path = Path.Combine(p.Store.Root, "_fetl", "scaled", $"{step.Node.Id.Short}.json")
        use log = Text.Json.JsonDocument.Parse(File.ReadAllText path)
        Assert.AreEqual("the content of 'scale' is different", log.RootElement.GetProperty("why").GetString())
