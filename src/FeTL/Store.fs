namespace FeTL

open System
open System.IO
open System.Security.Cryptography
open System.Text
open System.Threading
open System.Threading.Tasks

/// Plug point: a place that keeps files by key, for example `prices/AAPL-0123456789abcdef.parquet`.
/// `LocalStore` is the store of a folder. An S3 bucket is a different implementation of this interface.
type IStore =
    /// The address of the file of `key`, for a tool that reads by address: a path, or `s3://bucket/key`.
    abstract Uri: key: string -> string

    abstract Exists: key: string * token: CancellationToken -> Task<bool>

    /// Opens the file of `key` for reading, or returns `None` when the file does not exist.
    abstract TryOpenRead: key: string * token: CancellationToken -> Task<Stream option>

    abstract OpenRead: key: string * token: CancellationToken -> Task<Stream>

    /// Writes the file of `key` through a stream. The file is under `key` only after `write` ended with no failure:
    /// a reader never gets a part of a file.
    /// The result is the content hash of the file: equal files must have equal hashes.
    abstract Write: key: string * write: (Stream -> CancellationToken -> Task) * token: CancellationToken -> Task<Hash>

    /// The same as `Write`, for a tool that writes to an address, for example DuckDB: `write` gets that address.
    abstract WriteAt: key: string * write: (string -> CancellationToken -> Task) * token: CancellationToken -> Task<Hash>

    /// Puts a file of this computer in the store under `key`. With `take`, the store can move the file: the file
    /// is then not at its old place after the call. The file is under `key` only when it is complete.
    abstract Import: key: string * file: string * take: bool * token: CancellationToken -> Task

    /// Deletes the file of `key` if it exists.
    abstract Delete: key: string * token: CancellationToken -> Task

/// A stream for the `Write` of a store: it gives each block to SHA-256 and to the stream below it.
[<Sealed>]
type HashingStream(inner: Stream) =
    inherit Stream()
    let hash = IncrementalHash.CreateHash HashAlgorithmName.SHA256
    let mutable appended = 0L
    let mutable moved = false
    let mutable result: byte[] = null

    // The hash of the blocks is the hash of the file only if each block is after the block before it.
    let note (count: int) =
        if not moved && inner.CanSeek && inner.Position <> appended then
            moved <- true

        appended <- appended + int64 count

    let finish () =
        if isNull result then
            result <- hash.GetHashAndReset()
            hash.Dispose()

    /// The SHA-256 of the bytes, or nothing if the writer wrote at a position that is not the end. Some formats
    /// write a part of the file a second time: the store must then make the hash from the complete file.
    member _.Finish() : Hash option =
        finish ()
        if moved then None else Some(Hash(Convert.ToHexStringLower result))

    override _.CanRead = false
    override _.CanWrite = true
    override _.CanSeek = inner.CanSeek
    override _.Length = if inner.CanSeek then inner.Length else appended

    override _.Position
        with get () = if inner.CanSeek then inner.Position else appended
        and set value = inner.Position <- value

    override _.Seek(offset, origin) = inner.Seek(offset, origin)

    override _.SetLength value =
        moved <- true
        inner.SetLength value

    override _.Read(_: byte[], _: int, _: int) : int = raise (NotSupportedException())
    override _.Flush() = inner.Flush()
    override _.FlushAsync(token: CancellationToken) = inner.FlushAsync token

    override _.Write(buffer: byte[], offset: int, count: int) =
        note count
        if not moved then hash.AppendData(buffer, offset, count)
        inner.Write(buffer, offset, count)

    override _.Write(buffer: ReadOnlySpan<byte>) =
        note buffer.Length
        if not moved then hash.AppendData buffer
        inner.Write buffer

    override _.WriteAsync(buffer: byte[], offset: int, count: int, token: CancellationToken) : Task =
        note count
        if not moved then hash.AppendData(buffer, offset, count)
        inner.WriteAsync(buffer, offset, count, token)

    override _.WriteAsync(buffer: ReadOnlyMemory<byte>, token: CancellationToken) : ValueTask =
        note buffer.Length
        if not moved then hash.AppendData buffer.Span
        inner.WriteAsync(buffer, token)

    // A codec can release the stream that it got. The store releases the stream below.
    override _.Dispose(disposing: bool) =
        if disposing then
            finish ()

            if inner.CanWrite then
                inner.Flush()

/// A file in a store.
// `before` runs once before the first successful start of a write: the file of a node tells the engine there
// that its output changes. A failure in `before` is not cached so a retry can succeed.
[<Sealed>]
type Blob internal (store: IStore, key: string, defaultToken: CancellationToken, before: CancellationToken -> Task) =
    let mutable content: Hash option = None
    let gate = new SemaphoreSlim(1, 1)
    let mutable started = false

    let ensureStarted (token: CancellationToken) : Task =
        if Volatile.Read(&started) then
            Task.CompletedTask
        else
            task {
                do! gate.WaitAsync token

                try
                    if not started then
                        do! before token
                        Volatile.Write(&started, true)
                finally
                    gate.Release() |> ignore
            }

    new(store: IStore, key: string) = Blob(store, key, CancellationToken.None, fun _ -> Task.CompletedTask)

    member _.Store = store
    member _.Key = key
    member _.Uri = store.Uri key
    member _.Exists(?token: CancellationToken) = store.Exists(key, defaultArg token defaultToken)
    member _.OpenRead(?token: CancellationToken) = store.OpenRead(key, defaultArg token defaultToken)

    /// The content hash of the file, after `Write` or `WriteFile` of this value wrote it.
    member _.Content = content

    /// Writes the file through a stream: see `IStore.Write`.
    member _.Write(write: Stream -> Task, ?token: CancellationToken) : Task<unit> =
        let token = defaultArg token defaultToken

        task {
            do! ensureStarted token
            let! hash = store.Write(key, (fun stream _ -> write stream), token)
            content <- Some hash
        }

    /// Writes the file with a tool that writes to an address: see `IStore.WriteAt`.
    member _.WriteFile(write: string -> unit, ?token: CancellationToken) : Task<unit> =
        let token = defaultArg token defaultToken

        task {
            do! ensureStarted token

            let! hash =
                store.WriteAt(
                    key,
                    (fun address _ ->
                        write address
                        Task.CompletedTask),
                    token
                )

            content <- Some hash
        }

    override _.ToString() = store.Uri key

/// The store of a folder of this computer.
[<Sealed>]
type LocalStore(root: string) =
    let root = Path.TrimEndingDirectorySeparator(Path.GetFullPath root)
    let rootPrefix = if root.EndsWith Path.DirectorySeparatorChar then root else root + string Path.DirectorySeparatorChar

    let pathOf (key: string) =
        let path = Path.GetFullPath(Path.Combine(root, key))

        if not (path.StartsWith(rootPrefix, StringComparison.Ordinal)) then
            invalidArg "key" $"The key '{key}' is not in the folder of the store."

        path

    let hashFile (path: string) (token: CancellationToken) : Task<Hash> =
        task {
            use stream = File.OpenRead path
            let! bytes = SHA256.HashDataAsync(stream, token).AsTask()
            return Hash(Convert.ToHexStringLower bytes)
        }

    // A new file gets a temporary name in the folder of its final name, and then the final name. On one file
    // system, the change of a name is one step: a reader gets the old file or the complete new file.
    let commit (key: string) (token: CancellationToken) (write: string -> Task<'R>) : Task<'R> =
        task {
            token.ThrowIfCancellationRequested()
            let path = pathOf key
            let folder = Path.GetDirectoryName path
            Directory.CreateDirectory folder |> ignore
            // The temporary name keeps the extension: some tools select the format of a file from it.
            let temporary = Path.Combine(folder, $".tmp-{Guid.NewGuid():N}-{Path.GetFileName path}")
            let mutable committed = false

            try
                let! result = write temporary
                token.ThrowIfCancellationRequested()
                File.Move(temporary, path, true)
                committed <- true
                return result
            finally
                if not committed then
                    try
                        File.Delete temporary
                    with _ ->
                        ()
        }

    let writeStream (temporary: string) (token: CancellationToken) (write: Stream -> CancellationToken -> Task) : Task<Hash option> =
        task {
            use file = File.Create temporary
            use hashing = new HashingStream(file)
            do! write hashing token
            return hashing.Finish()
        }

    member _.Root = root

    interface IStore with
        member _.Uri key = pathOf key

        member _.Exists(key, token) =
            token.ThrowIfCancellationRequested()
            Task.FromResult(File.Exists(pathOf key))

        member _.TryOpenRead(key, token) =
            token.ThrowIfCancellationRequested()

            try
                Task.FromResult(Some(File.OpenRead(pathOf key) :> Stream))
            with
            | :? FileNotFoundException
            | :? DirectoryNotFoundException -> Task.FromResult None

        member _.OpenRead(key, token) =
            token.ThrowIfCancellationRequested()
            Task.FromResult(File.OpenRead(pathOf key) :> Stream)

        member _.Write(key, write, token) =
            commit key token (fun temporary ->
                task {
                    match! writeStream temporary token write with
                    | Some hash -> return hash
                    | None -> return! hashFile temporary token
                })

        member _.WriteAt(key, write, token) =
            commit key token (fun temporary ->
                task {
                    do! write temporary token
                    return! hashFile temporary token
                })

        member _.Import(key, file, take, token) =
            commit key token (fun temporary ->
                task {
                    if take then
                        File.Move(file, temporary)
                    else
                        use src = File.OpenRead file
                        use dst = File.Create temporary
                        do! src.CopyToAsync(dst, token)
                })
            :> Task

        member _.Delete(key, token) =
            token.ThrowIfCancellationRequested()

            try
                File.Delete(pathOf key)
            with :? DirectoryNotFoundException ->
                ()

            Task.CompletedTask

/// One read of the code of a node: what it read, and the content hash that it got.
type Read =
    {
        /// The id of the node that the code read, or the hash of an effect that a tracked handler answered.
        Key: Hash
        /// The hash of the content that the code got.
        Content: Hash
    }

/// What the output of a node is made from: the reads of the build, in their sequence.
type Trace =
    {
        /// The hash of the content hashes of the nodes in the arguments.
        Inputs: Hash
        /// Each read of the build: the nodes in the arguments first, then the reads of the code. A stamp of
        /// version 0.1.0 has no reads.
        Reads: Read[]
    }

/// What a sink keeps with an output, to know if the output is current.
type Stamp =
    {
        /// What the output is made from.
        Trace: Trace
        /// The hash of the content of the output.
        Content: Hash
    }

/// The stamp of a file of a store: a small file with the same key and the extension `stamp`.
// The text: the hash of the inputs, the hash of the content, then one line for each read (key, space, content).
// The first two lines are the stamp of version 0.1.0: that version made no trace.
module Stamp =
    let private keyOf (key: string) = key + ".stamp"
    let private isHash (text: string) = text.Length = 64

    /// The text of a stamp.
    let format (stamp: Stamp) : string =
        let text = StringBuilder()
        text.Append(stamp.Trace.Inputs.Value).Append('\n').Append(stamp.Content.Value).Append('\n') |> ignore

        for read in stamp.Trace.Reads do
            text.Append(read.Key.Value).Append(' ').Append(read.Content.Value).Append('\n') |> ignore

        text.ToString()

    /// The stamp of a text, or nothing for a text that is not a complete stamp.
    let parse (text: string) : Stamp option =
        let lines = text.Split('\n', StringSplitOptions.RemoveEmptyEntries ||| StringSplitOptions.TrimEntries)

        let readOf (line: string) : Read option =
            match line.Split ' ' with
            | [| key; content |] when isHash key && isHash content -> Some { Key = Hash key; Content = Hash content }
            | _ -> None

        if lines.Length < 2 || not (isHash lines[0] && isHash lines[1]) then
            None
        else
            let reads = lines[2..] |> Array.map readOf

            if Array.exists Option.isNone reads then
                None
            else
                Some
                    { Trace = { Inputs = Hash lines[0]; Reads = Array.map Option.get reads }
                      Content = Hash lines[1] }

    /// The stamp of the file of `key`, or nothing when the file or a complete stamp is missing.
    let read (store: IStore) (key: string) (token: CancellationToken) : Task<Stamp option> =
        task {
            match! store.TryOpenRead(keyOf key, token) with
            | None -> return None
            | Some stream ->
                use stream = stream
                let! hasFile = store.Exists(key, token)

                if not hasFile then
                    return None
                else
                    use reader = new StreamReader(stream)
                    let! text = reader.ReadToEndAsync token
                    return parse text
        }

    let write (store: IStore) (key: string) (stamp: Stamp) (token: CancellationToken) : Task<unit> =
        task {
            let bytes = Encoding.UTF8.GetBytes(format stamp)
            let! _ = store.Write(keyOf key, (fun stream ct -> stream.WriteAsync(bytes, 0, bytes.Length, ct)), token)
            return ()
        }

    /// Removes the stamp of `key` before the file changes: if the change stops before its end, the old stamp
    /// cannot say that the new file is current.
    let clear (store: IStore) (key: string) (token: CancellationToken) : Task<unit> =
        task { do! store.Delete(keyOf key, token) }

    /// Keeps the file of `key` and its stamp under `previous`, when the file has a complete stamp.
    let keep (store: IStore) (key: string) (previous: string) (token: CancellationToken) : Task<unit> =
        task {
            match! read store key token with
            | None -> ()
            | Some stamp ->
                do! clear store previous token

                let! _ =
                    store.Write(
                        previous,
                        (fun target ct ->
                            task {
                                use! source = store.OpenRead(key, ct)
                                do! source.CopyToAsync(target, ct)
                            }),
                        token
                    )

                do! write store previous stamp token
        }

/// Plug point: how a value of type 'T becomes the content of a file.
type Codec<'T> =
    {
        /// The extension of the file name, with no point: `json`, `parquet`.
        Ext: string
        Write: Stream -> 'T -> Task
        Read: Stream -> Task<'T>
    }

module Codec =
    /// A codec from two functions that do not wait.
    let create (ext: string) (write: Stream -> 'T -> unit) (read: Stream -> 'T) : Codec<'T> =
        { Ext = ext
          Write =
            fun stream value ->
                write stream value
                Task.CompletedTask
          Read = fun stream -> Task.FromResult(read stream) }
