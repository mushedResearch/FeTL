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

    abstract Exists: key: string -> Task<bool>

    abstract OpenRead: key: string -> Task<Stream>

    /// Writes the file of `key` through a stream. The file is under `key` only after `write` ended with no failure:
    /// a reader never gets a part of a file.
    /// The result is the content hash of the file: equal files must have equal hashes. The store has the bytes
    /// at the time of the write, thus FeTL does not read the file again for its hash. `HashingStream` makes the
    /// hash from a stream.
    abstract Write: key: string * write: (Stream -> Task) -> Task<Hash>

    /// The same as `Write`, for a tool that writes to an address, for example DuckDB: `write` gets that address.
    abstract WriteAt: key: string * write: (string -> Task) -> Task<Hash>

    /// Puts a file of this computer in the store under `key`. With `take`, the store can move the file: the file
    /// is then not at its old place after the call. The file is under `key` only when it is complete.
    /// The result is no hash: the caller read the file for its hash before the call.
    abstract Import: key: string * file: string * take: bool -> Task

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
        if inner.CanSeek && inner.Position <> appended then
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
        hash.AppendData(buffer, offset, count)
        inner.Write(buffer, offset, count)

    override _.Write(buffer: ReadOnlySpan<byte>) =
        note buffer.Length
        hash.AppendData buffer
        inner.Write buffer

    override _.WriteAsync(buffer: byte[], offset: int, count: int, token: CancellationToken) : Task =
        note count
        hash.AppendData(buffer, offset, count)
        inner.WriteAsync(buffer, offset, count, token)

    override _.WriteAsync(buffer: ReadOnlyMemory<byte>, token: CancellationToken) : ValueTask =
        note buffer.Length
        hash.AppendData buffer.Span
        inner.WriteAsync(buffer, token)

    // A codec can release the stream that it got. The store releases the stream below.
    override _.Dispose(disposing: bool) =
        if disposing then
            finish ()

            if inner.CanWrite then
                inner.Flush()

/// A file in a store.
// `before` runs one time, before the first write through this value: the file of a node tells the engine there
// that its output changes.
[<Sealed>]
type Blob internal (store: IStore, key: string, before: unit -> Task) =
    let mutable content: Hash option = None
    let first = lazy (before ())

    new(store: IStore, key: string) = Blob(store, key, (fun () -> Task.CompletedTask))

    member _.Store = store
    member _.Key = key
    member _.Uri = store.Uri key
    member _.Exists() = store.Exists key
    member _.OpenRead() = store.OpenRead key

    /// The content hash of the file, after `Write` or `WriteFile` of this value wrote it.
    member _.Content = content

    /// Writes the file through a stream: see `IStore.Write`.
    member _.Write(write: Stream -> Task) : Task<unit> =
        task {
            do! first.Value
            let! hash = store.Write(key, write)
            content <- Some hash
        }

    /// Writes the file with a tool that writes to an address: see `IStore.WriteAt`.
    member _.WriteFile(write: string -> unit) : Task<unit> =
        task {
            do! first.Value

            let! hash =
                store.WriteAt(
                    key,
                    fun address ->
                        write address
                        Task.CompletedTask
                )

            content <- Some hash
        }

    override _.ToString() = store.Uri key

/// The store of a folder of this computer.
[<Sealed>]
type LocalStore(root: string) =
    let root = Path.GetFullPath root

    let pathOf (key: string) =
        let path = Path.GetFullPath(Path.Combine(root, key))

        if not (path.StartsWith(root + string Path.DirectorySeparatorChar, StringComparison.Ordinal)) then
            invalidArg "key" $"The key '{key}' is not in the folder of the store."

        path

    let hashFile (path: string) : Task<Hash> =
        task {
            use stream = File.OpenRead path
            let! bytes = SHA256.HashDataAsync(stream).AsTask()
            return Hash(Convert.ToHexStringLower bytes)
        }

    // A new file gets a temporary name in the folder of its final name, and then the final name. On one file
    // system, the change of a name is one step: a reader gets the old file or the complete new file.
    // The result of `write` is the result of the commit, for example the content hash of the temporary file.
    let commit (key: string) (write: string -> Task<'R>) : Task<'R> =
        task {
            let path = pathOf key
            let folder = Path.GetDirectoryName path
            Directory.CreateDirectory folder |> ignore
            // The temporary name keeps the extension: some tools select the format of a file from it.
            let temporary = Path.Combine(folder, $".tmp-{Guid.NewGuid():N}-{Path.GetFileName path}")

            try
                let! result = write temporary
                File.Move(temporary, path, true)
                return result
            finally
                File.Delete temporary
        }

    let writeStream (temporary: string) (write: Stream -> Task) : Task<Hash option> =
        task {
            use file = File.Create temporary
            use hashing = new HashingStream(file)
            do! write hashing
            return hashing.Finish()
        }

    member _.Root = root

    interface IStore with
        member _.Uri key = pathOf key
        member _.Exists key = Task.FromResult(File.Exists(pathOf key))
        member _.OpenRead key = Task.FromResult(File.OpenRead(pathOf key) :> Stream)

        member _.Write(key, write) =
            commit key (fun temporary ->
                task {
                    // One pass for a writer that only appends. If not, the hash is from the complete file.
                    match! writeStream temporary write with
                    | Some hash -> return hash
                    | None -> return! hashFile temporary
                })

        // The tool wrote the file, thus the store reads it one time for the hash.
        member _.WriteAt(key, write) =
            commit key (fun temporary ->
                task {
                    do! write temporary
                    return! hashFile temporary
                })

        // The file goes to the temporary name first. In one file system, that move is a change of the name and
        // no byte is written. From a different file system, the system copies the file: the temporary name then
        // keeps a part of a file away from the final name.
        member _.Import(key, file, take) =
            commit key (fun temporary ->
                Task.Run<unit>(fun () ->
                    if take then
                        File.Move(file, temporary)
                    else
                        File.Copy(file, temporary)))
            :> Task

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

    let private writeText (store: IStore) (key: string) (text: string) : Task<unit> =
        task {
            let bytes = Encoding.UTF8.GetBytes text
            let! _ = store.Write(keyOf key, (fun stream -> stream.WriteAsync(bytes, 0, bytes.Length)))
            return ()
        }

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
    let read (store: IStore) (key: string) : Task<Stamp option> =
        task {
            let! hasFile = store.Exists key
            let! hasStamp = store.Exists(keyOf key)

            if not (hasFile && hasStamp) then
                return None
            else
                use! stream = store.OpenRead(keyOf key)
                use reader = new StreamReader(stream)
                let! text = reader.ReadToEndAsync()
                return parse text
        }

    let write (store: IStore) (key: string) (stamp: Stamp) : Task<unit> = writeText store key (format stamp)

    /// Makes the stamp of `key` not valid. Do this before the file changes: if the change stops before its end,
    /// the old stamp must not say that the new file is current.
    let clear (store: IStore) (key: string) : Task<unit> =
        task {
            let! hasStamp = store.Exists(keyOf key)

            if hasStamp then
                do! writeText store key "building"
        }

    /// Keeps the file of `key` and its stamp under `previous`, when the file has a complete stamp: the version
    /// before the next write. A store has no function that changes a name, thus this is a copy.
    let keep (store: IStore) (key: string) (previous: string) : Task<unit> =
        task {
            match! read store key with
            | None -> ()
            | Some stamp ->
                do! clear store previous

                let! _ =
                    store.Write(
                        previous,
                        fun target ->
                            task {
                                use! source = store.OpenRead key
                                do! source.CopyToAsync target
                            }
                    )

                do! write store previous stamp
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
