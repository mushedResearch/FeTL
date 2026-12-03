module FeTL.Tests.FileSetTests

open System
open System.IO
open System.Text
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support
open FeTL.Tests.StoreTests

/// A folder with a store and a work folder on one disk, and a store that records its imports.
type Bench() =
    let root = tempFolder ()
    let local = LocalStore(Path.Combine(root, "store"))
    let store = CountingStore local
    member _.Root = root
    member _.Local = local
    member _.Store = store
    member _.WorkFolder = Path.Combine(root, "work")
    member b.Engine() = Engine(workFolder = b.WorkFolder)

    /// The files of the store that are data: no stamp and no manifest.
    member _.DataFiles =
        if Directory.Exists local.Root then
            Directory.GetFiles(local.Root, "*", SearchOption.AllDirectories)
            |> Array.filter (fun path ->
                not (path.EndsWith ".stamp")
                && not (path.EndsWith ".files.json")
                && not (path.EndsWith ".files.previous.json"))
            |> Array.map (fun path -> Path.GetRelativePath(local.Root, path))
            |> Array.sort
        else
            [||]

let private sha (text: string) = Hash.ofBytes (Encoding.UTF8.GetBytes text)

[<TestClass>]
type FileSetTests() =

    [<TestMethod>]
    member _.ANodeRegistersTheFilesThatItsToolWrote() =
        let bench = Bench()
        let counter = Counter()
        let scratch = ref ""

        let pages (count: int) =
            Etl.files "pages" count bench.Store (fun out ->
                etl {
                    counter.Ran "pages"
                    scratch.Value <- out.Scratch
                    // The tool of the node: it writes files with names that the code does not know.
                    for index in 1..count do
                        File.WriteAllText(Path.Combine(out.Scratch, $"page-{index}.txt"), $"page {index}")

                    Directory.CreateDirectory(Path.Combine(out.Scratch, "sub")) |> ignore
                    File.WriteAllText(Path.Combine(out.Scratch, "sub", "index.txt"), "the index")
                    File.WriteAllText(Path.Combine(out.Scratch, "debug.log"), "not a part of the output")
                    do! out.RegisterFolder(out.Scratch, "*.txt")
                })

        let node = pages 2
        let set = wait (bench.Engine().Run node)

        // The files are in the sequence of their paths, each with its length and its SHA-256.
        Assert.AreEqual<(string * int64 * Hash) list>(
            [ "page-1.txt", 6L, sha "page 1"; "page-2.txt", 6L, sha "page 2"; "sub/index.txt", 9L, sha "the index" ],
            [ for file in set.Files -> file.Path, file.Length, file.Content ]
        )

        Assert.AreEqual("the index", File.ReadAllText(set.Blob("sub/index.txt").Uri))
        Assert.AreEqual(3, set.Blobs.Length)
        Assert.ThrowsExactly<ArgumentException>(fun () -> set.Blob "debug.log" |> ignore) |> ignore

        // The folder of the output, the manifest and the stamp have the key of the slot.
        let key = node.Slot.Key
        CollectionAssert.AreEqual([| $"{key}/page-1.txt"; $"{key}/page-2.txt"; $"{key}/sub/index.txt" |], bench.DataFiles)
        Assert.IsTrue(File.Exists(Path.Combine(bench.Local.Root, key + ".files.json")))
        Assert.IsTrue(File.Exists(Path.Combine(bench.Local.Root, key + ".files.json.stamp")))

        // The scratch folder is on the disk of the store, thus each file was moved. The folder is removed.
        Assert.AreEqual<(string * bool) list>(
            [ $"{key}/page-1.txt", true; $"{key}/page-2.txt", true; $"{key}/sub/index.txt", true ],
            bench.Store.Imports
        )

        Assert.IsTrue(scratch.Value.StartsWith(Path.Combine(bench.WorkFolder, "scratch")))
        Assert.IsFalse(Directory.Exists scratch.Value)

        // The second run reads the manifest and runs no code.
        let again = bench.Engine()
        let second = wait (again.Run(pages 2))
        Assert.AreEqual(1, counter["pages"])
        Assert.AreEqual(3, second.Files.Length)
        Assert.AreEqual<Action list>([ Reuse ], again.Steps |> List.map (fun step -> step.Action))

    [<TestMethod>]
    member _.AFailureWritesNoManifestAndRemovesTheScratchFolder() =
        let bench = Bench()
        let scratch = ref ""

        let broken =
            Etl.files "broken" () bench.Store (fun out ->
                etl {
                    scratch.Value <- out.Scratch
                    File.WriteAllText(Path.Combine(out.Scratch, "a.txt"), "a")
                    do! out.Register("a.txt", Path.Combine(out.Scratch, "a.txt"))
                    failwith "the tool failed"
                })

        let failure = failureOf (fun () -> bench.Engine().Run broken)
        Assert.AreEqual("the tool failed", failure.InnerException.Message)
        Assert.IsFalse(Directory.Exists scratch.Value)
        Assert.IsFalse(File.Exists(Path.Combine(bench.Local.Root, broken.Slot.Key + ".files.json")))
        // The file that the code registered stays, and no node uses it: the next run builds the node.
        CollectionAssert.AreEqual([| $"{broken.Slot.Key}/a.txt" |], bench.DataFiles)
        Assert.AreEqual<Action list>([ Build ], wait (bench.Engine().Plan broken) |> List.map (fun step -> step.Action))

    [<TestMethod>]
    member _.TheCodeCanWriteAFileOfTheSetThroughAStream() =
        let bench = Bench()

        let notes =
            Etl.files "notes" () bench.Store (fun out ->
                etl {
                    let bytes = Encoding.UTF8.GetBytes "from a stream"
                    do! out.Write("deep/note.txt", (fun stream -> stream.WriteAsync(bytes, 0, bytes.Length)))
                })

        let set = wait (bench.Engine().Run notes)
        Assert.AreEqual<(string * int64 * Hash) list>([ "deep/note.txt", 13L, sha "from a stream" ], [ for file in set.Files -> file.Path, file.Length, file.Content ])
        Assert.AreEqual("from a stream", File.ReadAllText(set.Blob("deep/note.txt").Uri))

    [<TestMethod>]
    member _.APathOfTheSetMustStayInTheSet() =
        let bench = Bench()

        let escape (path: string) =
            Etl.files "escape" path bench.Store (fun out ->
                etl {
                    let file = Path.Combine(out.Scratch, "a.txt")
                    File.WriteAllText(file, "a")
                    do! out.Register(path, file)
                })

        for path in [ "../a.txt"; "/a.txt"; "a/../../b.txt"; "" ] do
            let failure = failureOf (fun () -> bench.Engine().Run(escape path))
            Assert.IsInstanceOfType<ArgumentException> failure.InnerException |> ignore

    [<TestMethod>]
    member _.ANodeThatRunsInEachRunControlsTheNodesAfterItWithItsManifest() =
        let bench = Bench()
        let counter = Counter()
        // The data that only the tool can read: a folder stands for a remote system.
        let remote = Path.Combine(bench.Root, "remote")
        Directory.CreateDirectory remote |> ignore
        File.WriteAllText(Path.Combine(remote, "a.txt"), "a1")
        File.WriteAllText(Path.Combine(remote, "b.txt"), "b1")

        // Form 3: a tool that updates a folder. It runs in each run, and it copies only what changed.
        let mirror =
            Etl.files "mirror" Source.eachRun bench.Store (fun out ->
                etl {
                    counter.Ran "mirror"

                    for file in Directory.GetFiles out.Workspace do
                        if not (File.Exists(Path.Combine(remote, Path.GetFileName file))) then
                            File.Delete file

                    for file in Directory.GetFiles remote do
                        let target = Path.Combine(out.Workspace, Path.GetFileName file)

                        if not (File.Exists target) || File.ReadAllText target <> File.ReadAllText file then
                            File.Copy(file, target, true)

                    do! out.RegisterFolder out.Workspace
                })

        let index =
            Etl.node "index" mirror (Sink.file bench.Store json) (etl {
                let! set = mirror
                counter.Ran "index"
                return [ for file in set.Files -> file.Path + "=" + File.ReadAllText(set.Blob(file.Path).Uri) ] |> String.concat ","
            })

        let run () =
            bench.Store.ClearImports()
            let engine = bench.Engine()
            let value = wait (engine.Run index)
            value, bench.Store.Imports |> List.map (fun (key, take) -> Path.GetFileName key, take), actions engine.Steps

        let key = mirror.Slot.Key

        // The first run: each file goes to the store. A file of a workspace is copied, and it stays there.
        let value1, imports1, _ = run ()
        Assert.AreEqual("a.txt=a1,b.txt=b1", value1)
        Assert.AreEqual<(string * bool) list>([ "a.txt", false; "b.txt", false ], imports1)
        Assert.IsTrue(File.Exists(Path.Combine(bench.WorkFolder, "work", key, "a.txt")))

        // The second run: the tool runs, the files are the same, the store gets no file, the index does not run.
        let value2, imports2, steps2 = run ()
        Assert.AreEqual("a.txt=a1,b.txt=b1", value2)
        Assert.AreEqual<(string * bool) list>([], imports2)
        Assert.AreEqual<(string * Action) list>([ "each-run", Probe; "mirror", Build; "index", Reuse ], steps2)
        Assert.AreEqual((2, 1), (counter["mirror"], counter["index"]))

        // One file changed: the store gets that file only, and the index runs.
        File.WriteAllText(Path.Combine(remote, "b.txt"), "b2")
        let value3, imports3, steps3 = run ()
        Assert.AreEqual("a.txt=a1,b.txt=b2", value3)
        Assert.AreEqual<(string * bool) list>([ "b.txt", false ], imports3)
        Assert.AreEqual<(string * Action) list>([ "each-run", Probe; "mirror", Build; "index", Build ], steps3)

        // One file is gone: the store gets no file, the manifest is different, and the index runs.
        File.Delete(Path.Combine(remote, "a.txt"))
        let value4, imports4, _ = run ()
        Assert.AreEqual("b.txt=b2", value4)
        Assert.AreEqual<(string * bool) list>([], imports4)
        Assert.AreEqual((4, 3), (counter["mirror"], counter["index"]))
        // The file of the older build stays in the store, and the set does not have it.
        CollectionAssert.AreEqual([| $"{key}/a.txt"; $"{key}/b.txt" |], bench.DataFiles |> Array.filter (fun path -> path.StartsWith "mirror"))

    [<TestMethod>]
    member _.ABuildThatStoppedIsNotTrustedByTheNextBuild() =
        let bench = Bench()
        let content = ref "one"
        let fail = ref false

        let node =
            Etl.files "careful" Source.eachRun bench.Store (fun out ->
                etl {
                    let file = Path.Combine(out.Scratch, "x.txt")
                    File.WriteAllText(file, content.Value)
                    do! out.Register("x.txt", file)

                    if fail.Value then
                        failwith "stopped after the file"
                })

        let stored () = File.ReadAllText(Path.Combine(bench.Local.Root, node.Slot.Key, "x.txt"))
        wait (bench.Engine().Run node) |> ignore
        Assert.AreEqual("one", stored ())

        // The build stops after the store got the new file. The manifest still has the old hash.
        content.Value <- "two"
        fail.Value <- true
        failureOf (fun () -> bench.Engine().Run node) |> ignore
        Assert.AreEqual("two", stored ())

        // The old content again: the file is the file of the old manifest, and the store has a different file.
        content.Value <- "one"
        fail.Value <- false
        let set = wait (bench.Engine().Run node)
        Assert.AreEqual("one", stored ())
        Assert.AreEqual(sha "one", set.Files[0].Content)

    [<TestMethod>]
    member _.AWorkspaceNeedsTheWorkFolderOfTheEngine() =
        let bench = Bench()

        let needs =
            Etl.files "needs" () bench.Store (fun out ->
                etl {
                    File.WriteAllText(Path.Combine(out.Workspace, "a.txt"), "a")
                    do! out.RegisterFolder out.Workspace
                })

        let failure = failureOf (fun () -> Engine().Run needs)
        StringAssert.Contains(failure.Message, "Engine(workFolder")
        Assert.AreEqual(1, (wait (bench.Engine().Run needs)).Files.Length)

        // The same folders for code that is not a set of files.
        let folders =
            Etl.calc "folders" () (etl {
                let! scratch = Etl.scratch
                let! workspace = Etl.workspace
                return Directory.Exists scratch, workspace
            })

        let exists, workspace = wait (bench.Engine().Run folders)
        Assert.IsTrue exists
        Assert.AreEqual(Path.Combine(bench.WorkFolder, "work", folders.Slot.Key), workspace)

    [<TestMethod>]
    member _.ASourceOfTimeChangesOneTimeInEachPeriod() =
        let value (source: Node<DateTime>) = wait (Engine().Run source)
        let hour = Source.every (TimeSpan.FromHours 1.0)
        let first = value hour
        Assert.AreEqual(DateTimeKind.Utc, first.Kind)
        Assert.AreEqual(0, first.Minute + first.Second + first.Millisecond)
        Assert.IsTrue(DateTime.UtcNow - first < TimeSpan.FromHours 1.0)

        let short = Source.every (TimeSpan.FromMilliseconds 20.0)
        let before = value short
        pause 60
        Assert.AreNotEqual(before, value short)
        // Each run has a new value, and one run has one value.
        Assert.AreNotEqual(wait (Engine().Run Source.eachRun), wait (Engine().Run Source.eachRun))
        let engine = Engine()
        Assert.AreEqual(wait (engine.Run Source.eachRun), wait (engine.Run Source.eachRun))

    [<TestMethod>]
    member _.PreviousFileSetIsPreservedOnNoOpOrFailureAndRejectsBlobReads() =
        let store = LocalStore(tempFolder ())
        let trigger = Etl.param<int> "trigger"
        let mode = ref "v1"

        let writeText (text: string) (s: Stream) =
            let data = System.Text.Encoding.UTF8.GetBytes text
            s.WriteAsync(data, 0, data.Length)

        let site =
            Etl.files "site" trigger store (fun out ->
                etl {
                    let! _ = trigger

                    match mode.Value with
                    | "v1" -> do! out.Write("a.txt", writeText "one")
                    | "v2" ->
                        do! out.Write("a.txt", writeText "two")
                        do! out.Write("b.txt", writeText "b")
                    | "fail" ->
                        do! out.Write("a.txt", writeText "broken")
                        return failwith "interrupted build"
                    | _ -> ()
                })

        let checkPrev =
            Etl.node "check-prev" site (Sink.file store json) (etl {
                match!
                    Etl.changes
                        (fun (old: FileSet) (now: FileSet) ->
                            // Calling Blob or Blobs on a previous FileSet must throw InvalidOperationException.
                            Assert.ThrowsExactly<InvalidOperationException>(fun () -> old.Blob "a.txt" |> ignore)
                            |> ignore

                            Assert.ThrowsExactly<InvalidOperationException>(fun () -> old.Blobs |> ignore) |> ignore
                            let delta = Diff.files old now
                            delta.New |> Array.map _.Path)
                        site
                with
                | Delta added -> return String.concat "," added
                | Whole _ -> return "whole"
                | Same -> return "same"
            })

        let run (n: int) =
            let engine = Engine()
            engine.Set(trigger, n)
            wait (engine.Run checkPrev)

        // v1 -> v2 rotates v1 to files.previous.json and diffs cleanly while rejecting old.Blob/old.Blobs.
        Assert.AreEqual("whole", run 1)
        mode.Value <- "v2"
        Assert.AreEqual("b.txt", run 2)

        // Forced no-op rebuild with identical v2 files must NOT overwrite files.previous.json.
        let prevPath = Path.Combine(store.Root, site.Slot.Path "files.previous.json")
        let prevBefore = File.ReadAllText prevPath
        Assert.AreEqual("b.txt", run 3)
        Assert.AreEqual(prevBefore, File.ReadAllText prevPath)

        // Failed rebuild must NOT corrupt files.previous.json either.
        mode.Value <- "fail"
        let failingEngine = Engine()
        failingEngine.Set(trigger, 4)
        failureOf (fun () -> failingEngine.Run site) |> ignore
        Assert.AreEqual(prevBefore, File.ReadAllText prevPath)

    [<TestMethod>]
    member _.FolderSourceInvalidatesOnFileRenameWithSameLengthAndTime() =
        let dir = tempFolder ()
        let a = Path.Combine(dir, "a.txt")
        let b = Path.Combine(dir, "b.txt")
        let stamp = DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc)
        File.WriteAllText(a, "same")
        File.SetLastWriteTimeUtc(a, stamp)

        let folder = Source.folder dir
        let first = wait (Engine().Run folder)

        // Rename without changing file count, total length, or LastWriteTimeUtc.
        File.Move(a, b)
        File.SetLastWriteTimeUtc(b, stamp)
        let second = wait (Engine().Run folder)

        Assert.AreEqual(first.Files, second.Files)
        Assert.AreEqual(first.Length, second.Length)
        Assert.AreEqual(first.Modified, second.Modified)
        Assert.AreNotEqual(first.Digest, second.Digest)
        Assert.AreNotEqual(Hash.ofValue first, Hash.ofValue second)
