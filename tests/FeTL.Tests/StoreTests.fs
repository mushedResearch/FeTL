module FeTL.Tests.StoreTests

open System
open System.IO
open System.IO.Compression
open System.Text
open System.Threading
open System.Threading.Tasks
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL
open FeTL.Tests.Support

/// A store that counts how many times FeTL opens a file that is not a stamp, and records each import.
type CountingStore(inner: IStore) =
    let reads = ref 0
    let imports = System.Collections.Concurrent.ConcurrentQueue<string * bool>()
    member _.Reads = reads.Value

    /// The key and the `take` argument of each import, in the sequence of the keys.
    member _.Imports = imports |> Seq.sort |> List.ofSeq
    member _.ClearImports() = imports.Clear()

    interface IStore with
        member _.Uri key = inner.Uri key
        member _.Exists(key, token) = inner.Exists(key, token)

        member _.TryOpenRead(key, token) =
            if not (key.EndsWith ".stamp") then
                Interlocked.Increment reads |> ignore

            inner.TryOpenRead(key, token)

        member _.OpenRead(key, token) =
            if not (key.EndsWith ".stamp") then
                Interlocked.Increment reads |> ignore

            inner.OpenRead(key, token)

        member _.Write(key, write, token) = inner.Write(key, write, token)
        member _.WriteAt(key, write, token) = inner.WriteAt(key, write, token)

        member _.Import(key, file, take, token) =
            imports.Enqueue(key, take)
            inner.Import(key, file, take, token)

        member _.Delete(key, token) = inner.Delete(key, token)

let private bytesOf (text: string) = Encoding.UTF8.GetBytes text

[<TestClass>]
type StoreTests() =

    [<TestMethod>]
    member _.AWriteGivesTheHashOfTheFile() =
        let local = LocalStore(tempFolder ())
        let store = local :> IStore
        let data = Array.init 300_000 byte

        let hash =
            wait (
                store.Write(
                    "a/data.bin",
                    (fun stream _ ->
                        task {
                            // Blocks of each type of write.
                            stream.Write(data, 0, 1000)
                            stream.Write(ReadOnlySpan<byte>(data, 1000, 1000))
                            do! stream.WriteAsync(data, 2000, 1000)
                            do! stream.WriteAsync(ReadOnlyMemory<byte>(data, 3000, data.Length - 3000))
                        }),
                    CancellationToken.None
                )
            )

        let path = Path.Combine(local.Root, "a", "data.bin")
        CollectionAssert.AreEqual(data, File.ReadAllBytes path)
        Assert.AreEqual(Hash.ofBytes data, hash)

    [<TestMethod>]
    member _.AWriterThatMovesInTheStreamGetsTheHashOfTheFile() =
        let local = LocalStore(tempFolder ())

        // A format with a header that the writer completes after the data.
        let hash =
            wait (
                (local :> IStore)
                    .Write(
                        "data.bin",
                        (fun stream _ ->
                            stream.Write(bytesOf "????", 0, 4)
                            stream.Write(bytesOf "the data", 0, 8)
                            stream.Position <- 0L
                            stream.Write(bytesOf "HEAD", 0, 4)
                            Task.CompletedTask),
                        CancellationToken.None
                    )
            )

        Assert.AreEqual("HEADthe data", File.ReadAllText(Path.Combine(local.Root, "data.bin")))
        Assert.AreEqual(Hash.ofBytes (bytesOf "HEADthe data"), hash)

    [<TestMethod>]
    member _.AToolThatWritesToAnAddressGetsTheHashOfTheFile() =
        let local = LocalStore(tempFolder ())
        let blob = Blob(local, "out/report.txt")
        Assert.IsTrue blob.Content.IsNone
        wait (blob.WriteFile(fun path -> File.WriteAllText(path, "report")))
        Assert.AreEqual(Some(Hash.ofBytes (bytesOf "report")), blob.Content)
        Assert.AreEqual("report", File.ReadAllText blob.Uri)

    [<TestMethod>]
    member _.AnImportMovesOrCopiesAFileOfThisComputer() =
        let local = LocalStore(tempFolder ())
        let store = local :> IStore
        let folder = tempFolder ()
        let taken = Path.Combine(folder, "taken.txt")
        let kept = Path.Combine(folder, "kept.txt")
        File.WriteAllText(taken, "one")
        File.WriteAllText(kept, "two")

        wait (task { do! store.Import("in/taken.txt", taken, true, CancellationToken.None) })
        wait (task { do! store.Import("in/kept.txt", kept, false, CancellationToken.None) })

        Assert.AreEqual("one", File.ReadAllText(Path.Combine(local.Root, "in", "taken.txt")))
        Assert.AreEqual("two", File.ReadAllText(Path.Combine(local.Root, "in", "kept.txt")))
        Assert.IsFalse(File.Exists taken)
        Assert.IsTrue(File.Exists kept)
        // An import writes the file of a key again, and the folder keeps no temporary file.
        File.WriteAllText(kept, "three")
        wait (task { do! store.Import("in/kept.txt", kept, false, CancellationToken.None) })
        Assert.AreEqual("three", File.ReadAllText(Path.Combine(local.Root, "in", "kept.txt")))
        Assert.AreEqual(2, Directory.GetFiles(Path.Combine(local.Root, "in"), "*", SearchOption.AllDirectories).Length)

    [<TestMethod>]
    member _.AHashingStreamWorksOnAStreamThatCannotMove() =
        use memory = new MemoryStream()
        // A compression stream accepts no position, as an upload does.
        use upload = new GZipStream(memory, CompressionMode.Compress)
        let hashing = new HashingStream(upload)
        Assert.IsFalse hashing.CanSeek
        hashing.Write(bytesOf "abc", 0, 3)
        Assert.AreEqual(3L, hashing.Position)
        hashing.Write(bytesOf "def", 0, 3)
        // The stream can be released before the store asks for the hash.
        hashing.Dispose()
        Assert.AreEqual(Some(Hash.ofBytes (bytesOf "abcdef")), hashing.Finish())

    [<TestMethod>]
    member _.ABuildDoesNotReadTheOutput() =
        let local = LocalStore(tempFolder ())
        let store = CountingStore local

        // The codec releases the stream that it got, as a writer of text does.
        let text: Codec<string> =
            Codec.create
                "txt"
                (fun stream (value: string) ->
                    use writer = new StreamWriter(stream)
                    writer.Write value)
                (fun stream ->
                    use reader = new StreamReader(stream)
                    reader.ReadToEnd())

        let greeting = Etl.node "greeting" () (Sink.file store text) (etl { return "hello" })

        let copy =
            Etl.file "copy" greeting store "txt" (fun out ->
                etl {
                    let! value = greeting
                    do! out.WriteFile(fun path -> File.WriteAllText(path, value + " again"))
                })

        let engine = Engine()
        wait (engine.Ensure copy)
        Assert.AreEqual(0, store.Reads)

        // The content hash of each step is the SHA-256 of its file.
        for step in engine.Steps do
            let path = Path.Combine(local.Root, step.Node.Slot.Path "txt")
            Assert.AreEqual(Some(Hash.ofBytes (File.ReadAllBytes path)), step.Content)

        // The second run reads the stamps only, and the value of a node is read when a caller asks for it.
        let again = Engine()
        wait (again.Ensure copy)
        Assert.AreEqual(0, store.Reads)
        Assert.AreEqual("hello", wait (again.Run greeting))
        Assert.AreEqual(1, store.Reads)

    [<TestMethod>]
    member _.TheJsonCodecWritesNaN() =
        let store = LocalStore(tempFolder ())
        let values = [| 1.5; nan; infinity; -infinity |]
        let node = Etl.node "values" () (Sink.file store json) (etl { return values })
        wait (Engine().Ensure node)
        let text = File.ReadAllText(Path.Combine(store.Root, node.Slot.Path "json"))
        Assert.AreEqual("""[1.5,"NaN","Infinity","-Infinity"]""", text)
        let loaded = wait (Engine().Run node)
        Assert.AreEqual(1.5, loaded[0])
        Assert.IsTrue(Double.IsNaN loaded[1])
        Assert.AreEqual(infinity, loaded[2])
        Assert.AreEqual(-infinity, loaded[3])

    [<TestMethod>]
    member _.LocalStoreNormalizesTrailingSeparator() =
        let root = tempFolder () + string Path.DirectorySeparatorChar
        let local = LocalStore root
        let store = local :> IStore

        let hash =
            wait (
                store.Write(
                    "sub/item.txt",
                    (fun stream ct ->
                        let data = bytesOf "ok"
                        stream.WriteAsync(data, 0, data.Length, ct)),
                    CancellationToken.None
                )
            )

        Assert.AreEqual(Hash.ofText "ok", hash)
        Assert.IsTrue(wait (store.Exists("sub/item.txt", CancellationToken.None)))

        match wait (store.TryOpenRead("sub/item.txt", CancellationToken.None)) with
        | Some s ->
            use s = s
            use reader = new StreamReader(s)
            Assert.AreEqual("ok", reader.ReadToEnd())
        | None -> Assert.Fail "Expected TryOpenRead to return Some."

        wait (task { do! store.Delete("sub/item.txt", CancellationToken.None) })
        Assert.IsFalse(wait (store.Exists("sub/item.txt", CancellationToken.None)))
        Assert.IsTrue((wait (store.TryOpenRead("sub/item.txt", CancellationToken.None))).IsNone)

    [<TestMethod>]
    member _.BlobRetriesBeforeCallbackAfterTransientFailure() =
        let inner = LocalStore(tempFolder ()) :> IStore
        let mutable failFirstDelete = true

        let flakyStore =
            { new IStore with
                member _.Uri key = inner.Uri key
                member _.Exists(key, ct) = inner.Exists(key, ct)
                member _.TryOpenRead(key, ct) = inner.TryOpenRead(key, ct)
                member _.OpenRead(key, ct) = inner.OpenRead(key, ct)
                member _.Write(key, write, ct) = inner.Write(key, write, ct)
                member _.WriteAt(key, write, ct) = inner.WriteAt(key, write, ct)
                member _.Import(key, file, take, ct) = inner.Import(key, file, take, ct)

                member _.Delete(key, ct) =
                    if failFirstDelete then
                        failFirstDelete <- false
                        Task.FromException(IOException "transient clear error")
                    else
                        inner.Delete(key, ct) }

        let node =
            Etl.file "retry-blob" () flakyStore "txt" (fun out ->
                etl {
                    try
                        do! out.Write(fun s -> let b = bytesOf "first" in s.WriteAsync(b, 0, b.Length))
                    with :? IOException ->
                        do! out.Write(fun s -> let b = bytesOf "second" in s.WriteAsync(b, 0, b.Length))
                })

        let blob = wait (Engine().Run node)
        Assert.AreEqual("second", File.ReadAllText blob.Uri)

    [<TestMethod>]
    member _.CancelledWriteLeavesNoCommittedOrTemporaryFile() =
        let local = LocalStore(tempFolder ())
        let store = local :> IStore
        use cts = new CancellationTokenSource()

        let work =
            store.Write(
                "cancelled/file.bin",
                (fun stream _ ->
                    let data = bytesOf "partial"
                    stream.Write(data, 0, data.Length)
                    cts.Cancel()
                    Task.CompletedTask),
                cts.Token
            )

        let failure = failureOf (fun () -> work)
        Assert.IsInstanceOfType<OperationCanceledException> failure |> ignore
        Assert.IsFalse(wait (store.Exists("cancelled/file.bin", CancellationToken.None)))
        Assert.AreEqual(0, Directory.GetFiles(local.Root, "*", SearchOption.AllDirectories).Length)
