module FeTL.Tests.AsyncTests

open System
open System.Collections.Generic
open System.IO
open System.Threading
open System.Threading.Tasks
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support

/// An asynchronous sequence of the numbers 1 to `count`. It records the token that it got and its release.
type Numbers(count: int, events: ResizeArray<string>, tokens: ResizeArray<CancellationToken>) =
    interface IAsyncEnumerable<int> with
        member _.GetAsyncEnumerator(token: CancellationToken) =
            tokens.Add token
            let current = ref 0

            { new IAsyncEnumerator<int> with
                member _.Current = current.Value

                member _.MoveNextAsync() =
                    ValueTask<bool>(
                        task {
                            do! Task.Yield()
                            current.Value <- current.Value + 1
                            return current.Value <= count
                        }
                    )

                member _.DisposeAsync() =
                    events.Add "released"
                    ValueTask.CompletedTask }

[<TestClass>]
type AsyncTests() =

    [<TestMethod>]
    member _.LetGetsTheResultOfEachTypeOfTask() =
        let path = Path.Combine(tempFolder (), "text.txt")
        File.WriteAllText(path, " abc ")

        let all =
            Etl.calc "all" () (etl {
                // The compiler knows the type of each result at the next line: no annotation is necessary.
                let! text = File.ReadAllTextAsync path
                let trimmed = text.Trim()
                do! Task.Delay 1
                do! ValueTask.CompletedTask
                let! fromValueTask = ValueTask<int>(trimmed.Length)
                let doubled = fromValueTask.CompareTo 0 + fromValueTask * 2
                let! fromAsync = async { return trimmed.ToUpperInvariant() }
                let! fromCode = etl { return fromAsync.Length + doubled }
                do! Task.Yield()
                return trimmed, fromAsync, fromCode
            })

        Assert.AreEqual(("abc", "ABC", 10), wait (Engine().Run all))

    [<TestMethod>]
    member _.ReturnGetsTheResultOfEachTypeOfTask() =
        let run (code: Etl<int>) = wait (Engine().Run(Etl.calc "one" () code))
        Assert.AreEqual(1, run (etl { return! Task.FromResult 1 }))
        Assert.AreEqual(2, run (etl { return! ValueTask<int> 2 }))
        Assert.AreEqual(3, run (etl { return! async { return 3 } }))
        Assert.AreEqual(4, run (etl { return! etl { return 4 } }))

    [<TestMethod>]
    member _.AFailureOfATaskIsAFailureAtTheLet() =
        let guarded =
            Etl.calc "guarded" () (etl {
                try
                    do! ValueTask(Task.FromException(InvalidOperationException "no network"))
                    return "no failure"
                with :? InvalidOperationException as failure ->
                    return failure.Message
            })

        Assert.AreEqual("no network", wait (Engine().Run guarded))

    [<TestMethod>]
    member _.ForGetsTheItemsOfAnAsynchronousSequence() =
        let events = ResizeArray<string>()
        let tokens = ResizeArray<CancellationToken>()
        use source = new CancellationTokenSource()

        let total =
            Etl.calc "total" () (etl {
                let sum = ref 0

                for number in Numbers(4, events, tokens) do
                    do! Task.Yield()
                    sum.Value <- sum.Value + number

                // A sequence that is not asynchronous, in the same code.
                for number in [ 10; 20 ] do
                    sum.Value <- sum.Value + number

                return sum.Value
            })

        Assert.AreEqual(40, wait (Engine(cancellationToken = source.Token).Run total))
        CollectionAssert.AreEqual([| "released" |], events.ToArray())
        // The enumerator gets the token of the run.
        CollectionAssert.AreEqual([| source.Token |], tokens.ToArray())

    [<TestMethod>]
    member _.AFailureInAForReleasesTheEnumerator() =
        let events = ResizeArray<string>()

        let broken =
            Etl.calc "broken" () (etl {
                for number in Numbers(4, events, ResizeArray()) do
                    if number = 2 then
                        failwith "two"

                return 0
            })

        let failure = failureOf (fun () -> Engine().Run broken)
        Assert.AreEqual("two", failure.InnerException.Message)
        CollectionAssert.AreEqual([| "released" |], events.ToArray())

    [<TestMethod>]
    member _.TheCodeGetsTheTokenOfTheRun() =
        use source = new CancellationTokenSource()

        let tokens =
            Etl.calc "tokens" () (etl {
                let! fromEngine = Etl.cancellationToken
                // An `async` gets the same token, as its own token.
                let! fromAsync = async { return! Async.CancellationToken }
                return fromEngine, fromAsync
            })

        Assert.AreEqual((source.Token, source.Token), wait (Engine(cancellationToken = source.Token).Run tokens))
        Assert.AreEqual((CancellationToken.None, CancellationToken.None), wait (Engine().Run tokens))

    [<TestMethod>]
    member _.ACancellationStopsCodeThatWaits() =
        let store = LocalStore(tempFolder ())
        use source = new CancellationTokenSource()
        let started = TaskCompletionSource()
        let released = ref false
        let counter = Counter()

        // The task has no token: the engine stops the wait.
        let slow =
            Etl.node "slow" () (Sink.file store Codec.json) (etl {
                try
                    started.SetResult()
                    do! Task.Delay(TimeSpan.FromMinutes 10.0)
                    return 1
                finally
                    released.Value <- true
            })

        let after =
            Etl.node "after" slow (Sink.file store Codec.json) (etl {
                let! value = slow
                counter.Ran "after"
                return value + 1
            })

        let run = Engine(cancellationToken = source.Token).Run after
        started.Task.Wait()
        source.Cancel()

        // The failure is the cancellation, not the failure of a node.
        let failure = failureOf (fun () -> run)
        Assert.IsInstanceOfType<OperationCanceledException> failure |> ignore
        Assert.IsTrue released.Value
        Assert.AreEqual(0, counter["after"])
        // No output and no stamp: the next run builds the node.
        Assert.AreEqual(0, Directory.GetFiles(store.Root, "*", SearchOption.AllDirectories).Length)

    [<TestMethod>]
    member _.AnEngineWithACancelledTokenStartsNoCode() =
        use source = new CancellationTokenSource()
        source.Cancel()
        let counter = Counter()

        let node =
            Etl.calc "node" () (etl {
                counter.Ran "node"
                return 1
            })

        let failure = failureOf (fun () -> Engine(cancellationToken = source.Token).Run node)
        Assert.IsInstanceOfType<OperationCanceledException> failure |> ignore
        Assert.AreEqual(0, counter["node"])
