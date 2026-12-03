module FeTL.Tests.PlugTests

open System
open System.Collections.Concurrent
open System.IO
open System.Threading
open System.Threading.Tasks
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support

/// An example of a store that is not a folder: the files are in memory.
type MemoryStore() =
    let files = ConcurrentDictionary<string, byte[]>()
    member _.Keys = files.Keys |> Seq.sort |> List.ofSeq

    interface IStore with
        member _.Uri key = $"memory://{key}"
        member _.Exists(key, _) = Task.FromResult(files.ContainsKey key)

        member _.TryOpenRead(key, _) =
            match files.TryGetValue key with
            | true, data -> Task.FromResult(Some(new MemoryStream(data) :> Stream))
            | false, _ -> Task.FromResult None

        member _.OpenRead(key, _) = Task.FromResult(new MemoryStream(files[key]) :> Stream)

        member _.Write(key, write, token) =
            task {
                use memory = new MemoryStream()
                do! write memory token
                let bytes = memory.ToArray()
                files[key] <- bytes
                return Hash.ofBytes bytes
            }

        member _.WriteAt(_, _, _) = raise (NotSupportedException "This store has no address that a tool can write to.")

        // As an upload: the store reads the file, and the file stays.
        member _.Import(key, file, _, _) =
            files[key] <- File.ReadAllBytes file
            Task.CompletedTask

        member _.Delete(key, _) =
            files.TryRemove key |> ignore
            Task.CompletedTask

/// An example of an effect of a plug-in: a question to a service that the engine has.
type Lookup =
    | Lookup of key: string
    interface IEffect<int>

/// An interface-typed effect implemented by concrete request types.
type IComputeEffect =
    inherit IEffect<int>
    abstract Value: int

type DoubleValue =
    { Input: int }
    interface IComputeEffect with
        member x.Value = x.Input * 2

type ReadCounter =
    | ReadCounter of name: string
    interface IEffect<int>

let lookup (key: string) : Etl<int> = Etl.perform (Lookup key)

[<TestClass>]
type PlugTests() =

    [<TestMethod>]
    member _.ADifferentStoreKeepsTheOutputs() =
        let store = MemoryStore()
        let counter = Counter()

        let squares (count: int) =
            Etl.node "squares" count (Sink.file store floats) (etl {
                counter.Ran "squares"
                return Array.init count (fun i -> float (i * i))
            })

        CollectionAssert.AreEqual([| 0.0; 1.0; 4.0 |], wait (Engine().Run(squares 3)))
        CollectionAssert.AreEqual([| 0.0; 1.0; 4.0 |], wait (Engine().Run(squares 3)))
        Assert.AreEqual(1, counter["squares"])
        // The output and its stamp.
        Assert.AreEqual(2, store.Keys.Length)
        Assert.IsTrue(store.Keys |> List.forall (fun key -> key.StartsWith "squares/3-"))
        Assert.IsTrue(store.Keys |> List.exists (fun key -> key.EndsWith ".f64.stamp"))

    [<TestMethod>]
    member _.AFileNodeWritesItsFileItself() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()

        let report (title: string) =
            Etl.file "report" title store "txt" (fun out ->
                etl {
                    counter.Ran "report"
                    // A tool that writes to a path: the store gives a temporary path, then the final name.
                    do! out.WriteFile(fun path -> File.WriteAllText(path, $"# {title}"))
                })

        let first = wait (Engine().Run(report "Sales"))
        Assert.AreEqual("# Sales", File.ReadAllText first.Uri)
        Assert.IsTrue(first.Key.StartsWith "report/Sales-" && first.Key.EndsWith ".txt")

        let second = wait (Engine().Run(report "Sales"))
        Assert.AreEqual(first.Uri, second.Uri)
        Assert.AreEqual(1, counter["report"])

    [<TestMethod>]
    member _.AFailureInAFileNodeKeepsNoFile() =
        let store = LocalStore(tempFolder ())

        let broken =
            Etl.file "broken" () store "txt" (fun out ->
                etl {
                    do!
                        out.WriteFile(fun path ->
                            File.WriteAllText(path, "a part of the file")
                            failwith "the disk is full")
                })

        let failure = failureOf (fun () -> Engine().Run broken)
        Assert.AreEqual("the disk is full", failure.InnerException.Message)
        Assert.AreEqual(0, Directory.GetFiles(store.Root, "*", SearchOption.AllDirectories).Length)

        let forgets = Etl.file "forgets" () store "txt" (fun _ -> etl { return () })
        StringAssert.Contains((failureOf (fun () -> Engine().Run forgets)).Message, "did not write its file")

    [<TestMethod>]
    member _.AHandlerAnswersTheEffectOfAPlugIn() =
        let lengths =
            Etl.calc "lengths" () (etl {
                let! first = lookup "abc"
                let! second = lookup "de"
                return first + second
            })

        let engine = Engine()
        engine.Handle(fun (Lookup key) -> task { return key.Length })
        Assert.AreEqual(5, wait (engine.Run lengths))

    [<TestMethod>]
    member _.AnInterfaceTypedHandlerMatchesConcreteEffects() =
        let doubled = Etl.calc "doubled" () (etl { return! Etl.perform { Input = 21 } })
        let engine = Engine()
        engine.Handle<IComputeEffect, int>(fun eff -> Task.FromResult eff.Value)
        Assert.AreEqual(42, wait (engine.Run doubled))

    [<TestMethod>]
    member _.RepeatedHandleReadWithChangingAnswerIsNotDropped() =
        let store = LocalStore(tempFolder ())
        let counter = Counter()
        let secondValue = ref 2

        let pair =
            Etl.node "pair" () (Sink.file store json) (etl {
                let! a = Etl.perform (ReadCounter "seq")
                let! b = Etl.perform (ReadCounter "seq")
                counter.Ran "pair"
                return a + b
            })

        let run () =
            let calls = ref 0
            let engine = Engine()

            engine.HandleRead(fun (ReadCounter _) ->
                let n = Interlocked.Increment calls
                Task.FromResult(if n = 1 then 1 else secondValue.Value))

            let value = wait (engine.Run pair)
            value, (engine.Steps |> List.find (fun s -> s.Node.Name = "pair")).Action

        Assert.AreEqual((3, Build), run ())
        Assert.AreEqual((3, Reuse), run ())
        Assert.AreEqual(1, counter["pair"])

        // Only the second read of the same effect changed -> must rebuild!
        secondValue.Value <- 10
        Assert.AreEqual((11, Build), run ())
        Assert.AreEqual(2, counter["pair"])

    [<TestMethod>]
    member _.AnEffectWithNoHandlerIsAFailureAtItsPlace() =
        let direct = Etl.calc "direct" () (etl { return! lookup "abc" })
        let failure = failureOf (fun () -> Engine().Run direct)
        Assert.AreEqual("direct", (failure :?> NodeFailedException).Node.Name)
        Assert.IsInstanceOfType<UnhandledEffect> failure.InnerException |> ignore

        let guarded =
            Etl.calc "guarded" () (etl {
                try
                    return! lookup "abc"
                with UnhandledEffect name ->
                    return name.Length
            })

        Assert.AreEqual("Lookup".Length, wait (Engine().Run guarded))

    [<TestMethod>]
    member _.AFailureOfAHandlerIsAFailureOfTheNode() =
        let asks = Etl.calc "asks" () (etl { return! lookup "abc" })
        let engine = Engine()
        engine.Handle(fun (Lookup _) -> task { return (failwith "the service is down": int) })
        Assert.AreEqual("the service is down", (failureOf (fun () -> engine.Run asks)).InnerException.Message)
