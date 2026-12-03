/// The tests need Linux (/proc) with bash, sleep, cat and GNU cp.
module FeTL.Tests.ProcessTests

open System
open System.Diagnostics
open System.IO
open System.Threading
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support
open FeTL.Tests.FileSetTests

/// The ids of the processes whose command line has the text.
let private alive (text: string) : int list =
    Directory.GetDirectories "/proc"
    |> Array.choose (fun folder ->
        match Int32.TryParse(Path.GetFileName folder) with
        | true, pid when pid <> Environment.ProcessId ->
            try
                if File.ReadAllText(Path.Combine(folder, "cmdline")).Replace('\000', ' ').Contains text then Some pid else None
            with _ ->
                None
        | _ -> None)
    |> List.ofArray

/// Waits until the number of the processes with the text is `count`, for a maximum of 60 seconds.
let private waitFor (text: string) (count: int) : int =
    let watch = Stopwatch.StartNew()

    while (alive text).Length <> count && watch.Elapsed < TimeSpan.FromSeconds 60.0 do
        pause 20

    (alive text).Length

/// A time for `sleep` that no other process has: it identifies the processes of one test.
let private uniqueSeconds () = $"30.{Random.Shared.Next(100000, 999999)}"

let private bash (script: string) = Proc.Spec("bash", arguments = [ "-c"; script ])

let private run (code: Etl<'T>) : 'T = wait (Engine().Run(Etl.calc "process" () code))

[<TestClass>]
type ProcessTests() =

    [<TestMethod>]
    member _.TheResultHasTheOutputTheErrorOutputAndTheExitCode() =
        let result = run (Proc.Run(bash "echo one; echo two; echo problem >&2; exit 3", okExitCodes = [ 0; 3 ]))
        Assert.AreEqual({ ExitCode = 3; Text = "one\ntwo"; Error = "problem" }, result)

        // No line end at the end of the output, and an empty line in it.
        let odd = run (Proc.Run(bash "printf 'a\\n\\nb'"))
        Assert.AreEqual("a\n\nb", odd.Text)

    [<TestMethod>]
    member _.AnExitCodeThatIsNotAcceptedIsAFailureOfTheNode() =
        let failing = Etl.calc "failing" () (etl { return! Proc.Run(bash "echo started; echo 'no such table' >&2; exit 2") })
        let failure = failureOf (fun () -> Engine().Run failing)
        Assert.AreEqual("failing", (failure :?> NodeFailedException).Node.Name)
        let cause = failure.InnerException :?> ProcessFailedException
        Assert.AreEqual(2, cause.Output.ExitCode)
        Assert.AreEqual("started", cause.Output.Text)
        StringAssert.Contains(cause.Message, "exit code 2")
        StringAssert.Contains(cause.Message, "bash -c")
        StringAssert.Contains(cause.Message, "no such table")

    [<TestMethod>]
    member _.AProgramThatDoesNotExistIsAFailureOfTheNode() =
        let missing = Etl.calc "missing" () (etl { return! Proc.Run("fetl-no-such-program") })
        let failure = failureOf (fun () -> Engine().Run missing)
        Assert.AreEqual("missing", (failure :?> NodeFailedException).Node.Name)

    [<TestMethod>]
    member _.AProcessWithMuchOutputEndsAndNoTextIsLost() =
        // 10,000 lines of 100 characters to the output and to the error output, at the same time.
        let lines (c: char) = $"for i in $(seq 10000); do printf '%%0100d\\n' 0; done | tr 0 {c}"
        let watch = Stopwatch.StartNew()
        let result = run (Proc.Run(bash $"({lines 'x'}) & ({lines 'y'} >&2); wait"))
        let count (c: char) (text: string) = text |> Seq.filter (fun x -> x = c) |> Seq.length
        Assert.AreEqual((1_000_000, 0), (count 'x' result.Text, count 'y' result.Text))
        Assert.AreEqual((0, 1_000_000), (count 'x' result.Error, count 'y' result.Error))
        Assert.AreEqual(10_000, result.Text.Split('\n').Length)

        // One line of 1 MB with no line end, to each.
        let one = run (Proc.Run(bash "head -c 1000000 /dev/zero | tr '\\0' x; head -c 1000000 /dev/zero | tr '\\0' y >&2"))
        Assert.AreEqual((1_000_000, 1_000_000), (one.Text.Length, one.Error.Length))
        Assert.IsTrue(watch.Elapsed < TimeSpan.FromSeconds 20.0)

    [<TestMethod>]
    member _.ACancellationStopsTheProcessAndTheProcessesThatItStarted() =
        let seconds = uniqueSeconds ()
        use source = new CancellationTokenSource()
        // The shell starts `sleep` as a second process.
        let sleeping = Etl.calc "sleeping" () (etl { return! Proc.Run(bash $"sleep {seconds}; echo not here") })
        let work = Engine(cancellationToken = source.Token).Run sleeping
        Assert.AreEqual(2, waitFor seconds 2)

        source.Cancel()
        let failure = failureOf (fun () -> work)
        Assert.IsInstanceOfType<OperationCanceledException> failure |> ignore
        Assert.AreEqual(0, waitFor seconds 0)

    [<TestMethod>]
    member _.APreCancelledTokenDoesNotStartTheProcess() =
        let marker = Path.Combine(tempFolder (), "started.txt")
        use source = new CancellationTokenSource()
        source.Cancel()
        let node = Etl.calc "never" () (etl { return! Proc.Run(bash $"echo ran > '{marker}'") })
        let failure = failureOf (fun () -> Engine(cancellationToken = source.Token).Run node)
        Assert.IsInstanceOfType<OperationCanceledException> failure |> ignore
        Assert.IsFalse(File.Exists marker)

    [<TestMethod>]
    member _.TimeoutStopsTheProcessAfterItsTime() =
        let seconds = uniqueSeconds ()

        let slow =
            Etl.calc "slow" () (etl {
                return! Proc.Run("bash", arguments = [ "-c"; $"sleep {seconds}; echo not here" ], timeout = TimeSpan.FromMilliseconds 300.0)
            })

        let watch = Stopwatch.StartNew()
        let failure = failureOf (fun () -> Engine().Run slow)
        Assert.IsInstanceOfType<TimeoutException> failure.InnerException |> ignore
        StringAssert.Contains(failure.Message, "300 ms")
        Assert.IsTrue(watch.Elapsed < TimeSpan.FromSeconds 10.0)
        Assert.AreEqual(0, waitFor seconds 0)

    [<TestMethod>]
    member _.TheSpecGivesTheFolderTheEnvironmentAndTheInput() =
        let bench = Bench()
        let folder = tempFolder ()

        let described =
            Etl.calc "described" () (etl {
                let! scratch = Etl.scratch
                // With no folder in the spec, the process runs in the scratch folder of the node.
                let! inScratch = Proc.Run(bash "pwd")

                let! explicit =
                    Proc.Run(
                        "bash",
                        arguments = [ "-c"; "pwd; echo $FETL_TEST_NAME; cat" ],
                        workingDirectory = folder,
                        environment = [ ("FETL_TEST_NAME", "a value") ],
                        input = "from the input"
                    )

                return scratch, inScratch.Text, explicit.Text
            })

        let scratch, inScratch, explicit = wait (bench.Engine().Run described)
        Assert.AreEqual(scratch, inScratch)
        Assert.AreEqual($"{folder}\na value\nfrom the input", explicit)

    [<TestMethod>]
    member _.ACommandOfAShellKeepsItsQuotationMarks() =
        let result = run (Proc.Shell("echo \"a  b\" 'c  d' | tr a-z A-Z", shell = Bash))
        Assert.AreEqual("A  B C  D", result.Text)

        // Raw argument text passed verbatim.
        let text = run (Proc.Run("bash", argumentText = "-c \"echo from a text\""))
        Assert.AreEqual("from a text", text.Text)

    [<TestMethod>]
    member _.OnLineGetsEachLineWhileTheProcessRuns() =
        let lines = Collections.Concurrent.ConcurrentQueue<string>()
        let result = run (Proc.Run(bash "echo one; echo two >&2; echo three", onLine = lines.Enqueue))
        CollectionAssert.AreEquivalent([| "one"; "two"; "three" |], lines.ToArray())
        Assert.AreEqual("one\nthree", result.Text)

    [<TestMethod>]
    member _.TheVersionOfAToolIsASource() =
        let version = Proc.Version("bash", [ "--version" ])
        Assert.IsTrue version.IsSource
        StringAssert.StartsWith(wait (Engine().Run version), "GNU bash")

    [<TestMethod>]
    member _.AProcessThatWritesFilesIsANodeWithASetOfFiles() =
        let bench = Bench()
        let starts = Path.Combine(bench.Root, "starts.log")
        let bashVersion = Proc.Version("bash", [ "--version" ])

        // Form 1: the output is made from the arguments only. The tool writes to the scratch folder.
        let parts (count: int) =
            Etl.files "parts" (count, bashVersion) bench.Store (fun out ->
                etl {
                    let! _ = Proc.Run(bash $"echo start >> '{starts}'; for i in $(seq {count}); do echo part $i > part-$i.txt; done; echo noise > run.log")
                    do! out.RegisterFolder(out.Scratch, "part-*.txt")
                })

        let set = wait (bench.Engine().Run(parts 3))
        CollectionAssert.AreEqual([| "part-1.txt"; "part-2.txt"; "part-3.txt" |], set.Files |> Array.map (fun file -> file.Path))
        Assert.AreEqual("part 2\n", File.ReadAllText(set.Blob("part-2.txt").Uri))

        // The second run starts no process.
        wait (bench.Engine().Run(parts 3)) |> ignore
        Assert.AreEqual(1, File.ReadAllLines(starts).Length)
        // A different argument is a different node, with its own output.
        Assert.AreEqual(2, (wait (bench.Engine().Run(parts 2))).Files.Length)
        Assert.AreEqual(2, File.ReadAllLines(starts).Length)

    [<TestMethod>]
    member _.AProcessThatUpdatesAFolderStartsInEachRun() =
        let bench = Bench()
        let counter = Counter()
        let remote = Path.Combine(bench.Root, "remote")
        Directory.CreateDirectory remote |> ignore
        File.WriteAllText(Path.Combine(remote, "a.txt"), "a1")

        // Form 3: only the tool can find a change. It starts in each run, in a workspace that stays.
        let mirror =
            Etl.files "mirror" Source.eachRun bench.Store (fun out ->
                etl {
                    let! _ = Proc.Run(bash $"cp -u '{remote}'/* '{out.Workspace}'/")
                    counter.Ran "mirror"
                    do! out.RegisterFolder out.Workspace
                })

        let total =
            Etl.node "total" mirror (Sink.file bench.Store json) (etl {
                let! set = mirror
                counter.Ran "total"
                return set.Files |> Array.sumBy (fun file -> file.Length)
            })

        Assert.AreEqual(2L, wait (bench.Engine().Run total))
        Assert.AreEqual(2L, wait (bench.Engine().Run total))
        // The tool started two times. The files were the same, thus the node after it ran one time.
        Assert.AreEqual((2, 1), (counter["mirror"], counter["total"]))

        File.WriteAllText(Path.Combine(remote, "b.txt"), "b12")
        Assert.AreEqual(5L, wait (bench.Engine().Run total))
        Assert.AreEqual((3, 2), (counter["mirror"], counter["total"]))

    [<TestMethod>]
    member _.PreCancelledTokenDoesNotStartProcess() =
        let folder = tempFolder ()
        let marker = Path.Combine(folder, "started.txt")
        use cts = new CancellationTokenSource()

        let node =
            Etl.calc "pre-cancelled" () (etl {
                // Cancel inside the node right before launching the process so Launch.run receives a cancelled token.
                cts.Cancel()
                return! Proc.Run("bash", arguments = [ "-c"; $"echo ran > '{marker}'" ], workingDirectory = folder)
            })

        let failure = failureOf (fun () -> Engine(cancellationToken = cts.Token).Run node)
        Assert.IsInstanceOfType<OperationCanceledException> failure |> ignore
        Assert.IsFalse(File.Exists marker, "Process should not have started for an already-cancelled token.")
