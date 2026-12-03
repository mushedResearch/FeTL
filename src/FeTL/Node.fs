namespace FeTL

open System
open System.Collections.Concurrent
open System.Collections.Generic
open System.IO
open System.Security.Cryptography
open System.Text
open System.Text.Json
open System.Threading
open System.Threading.Tasks

/// Plug point: where a node keeps its output, and how. `Sink.file` is the sink for a file in a store.
/// A table of a database is a different sink.
type Sink<'T> =
    {
        /// The stamp of the output of the slot, or nothing when the sink has no complete output.
        Stamp: Slot -> CancellationToken -> Task<Stamp option>
        /// Keeps the result of the code of the node, with the trace of the build.
        /// Equal outputs must have equal hashes so downstream nodes do not run again.
        /// `Save` must invalidate the old stamp before modifying the output.
        Save: Slot -> Trace -> 'T -> CancellationToken -> Task<'T * Hash>
        /// The value of an output that has a stamp.
        Load: Slot -> CancellationToken -> Task<'T>
        /// The version of the output before the current one, with its content hash, or nothing when the sink
        /// does not keep it: see `Sink.noPrevious`.
        Previous: Slot -> CancellationToken -> Task<('T * Hash) option>
    }

module Sink =
    /// `Previous` of a sink that keeps only the current version.
    let noPrevious (_: Slot) (_: CancellationToken) : Task<('T * Hash) option> = Task.FromResult None

    let private files (store: IStore) (codec: Codec<'T>) (keep: bool) : Sink<'T> =
        let load (key: string) (token: CancellationToken) : Task<'T> =
            task {
                use! stream = store.OpenRead(key, token)
                return! codec.Read stream
            }

        let previousKey (slot: Slot) = slot.Path("previous." + codec.Ext)

        { Stamp = fun slot token -> Stamp.read store (slot.Path codec.Ext) token
          Save =
            fun slot trace value token ->
                task {
                    let key = slot.Path codec.Ext

                    if not keep then
                        do! Stamp.clear store key token
                        let! content = store.Write(key, (fun stream _ -> codec.Write stream value), token)
                        do! Stamp.write store key { Trace = trace; Content = content } token
                        return value, content
                    else
                        match! Stamp.read store key token with
                        | None ->
                            do! Stamp.clear store key token
                            let! content = store.Write(key, (fun stream _ -> codec.Write stream value), token)
                            do! Stamp.write store key { Trace = trace; Content = content } token
                            return value, content
                        | Some oldStamp ->
                            // Buffer to compare hash before rotating `.previous`: a no-op rebuild or failed
                            // serialization never destroys the actual previous version.
                            use buffer = new MemoryStream()
                            do! codec.Write buffer value
                            let bytes = buffer.ToArray()
                            let content = Hash.ofBytes bytes

                            if content = oldStamp.Content then
                                do! Stamp.write store key { Trace = trace; Content = content } token
                                return value, content
                            else
                                do! Stamp.keep store key (previousKey slot) token
                                do! Stamp.clear store key token
                                let! written = store.Write(key, (fun s ct -> s.WriteAsync(bytes, 0, bytes.Length, ct)), token)
                                do! Stamp.write store key { Trace = trace; Content = written } token
                                return value, written
                }
          Load = fun slot token -> load (slot.Path codec.Ext) token
          Previous =
            fun slot token ->
                if not keep then
                    noPrevious slot token
                else
                    task {
                        match! Stamp.read store (previousKey slot) token with
                        | None -> return None
                        | Some stamp ->
                            let! value = load (previousKey slot) token
                            return Some(value, stamp.Content)
                    } }

    /// The sink of a value that a codec writes to a file of a store.
    let file (store: IStore) (codec: Codec<'T>) : Sink<'T> = files store codec false

    /// The same sink, which also keeps the version before the current one: a second file with `previous` before
    /// its extension. `Etl.changes` then gives the difference between the two versions.
    let fileWithPrevious (store: IStore) (codec: Codec<'T>) : Sink<'T> = files store codec true

/// What the engine does for a node. Type-erased so the engine can drive nodes of any type.
type internal NodeOps =
    { Stamp: Slot -> CancellationToken -> Task<Stamp option>
      Load: Slot -> CancellationToken -> Task<obj>
      Save: Slot -> Trace -> obj -> CancellationToken -> Task<obj * Hash>
      Previous: Slot -> CancellationToken -> Task<(obj * Hash) option>
      Run: IRunContext -> Task<obj> }

/// A second concurrency limit for nodes that share it, for example nodes that open a large store.
[<Sealed>]
type Limit(places: int) =
    do
        if places < 1 then
            invalidArg "places" "A limit must have one place or more."

    let gate = new SemaphoreSlim(places)
    member _.Places = places
    member internal _.Gate = gate

/// One step of a pipeline: a name, arguments and code. See `Node<'T>`.
[<AbstractClass>]
type Node internal (name: string, args: string, label: string, deps: Node[], isSource: bool, isStored: bool, limit: Limit option, ops: NodeOps) =
    // The "1" is the code-version placeholder from v0.1.0, kept so node IDs remain stable across versions.
    let id = Hash.ofText $"fetl-1|{name}|1|{args}"

    member _.Name = name
    member _.Args = args
    member _.Label = label
    member _.Deps = deps
    member _.Id = id
    member _.Slot: Slot = { Name = name; Label = label; Id = id }
    member _.IsSource = isSource
    member _.IsStored = isStored
    member internal _.Limit = limit
    member internal _.Ops = ops

    override _.ToString() = if label = "" then name else $"{name}({label})"

    interface IHashable with
        member _.HashText = "node:" + id.Value

/// A node whose value has the type `'T`.
[<Sealed>]
type Node<'T> internal (name, args, label, deps, isSource, sink: Sink<'T> option, limit: Limit option, body: Etl<'T>) =
    inherit
        Node(
            name,
            args,
            label,
            deps,
            isSource,
            sink.IsSome,
            limit,
            { Stamp =
                fun slot token ->
                    match sink with
                    | Some sink -> sink.Stamp slot token
                    | None -> Task.FromResult None
              Load =
                fun slot token ->
                    task {
                        let! value = sink.Value.Load slot token
                        return box value
                    }
              Save =
                fun slot trace value token ->
                    task {
                        let! saved, content = sink.Value.Save slot trace (unbox<'T> value) token
                        return box saved, content
                    }
              Previous =
                fun slot token ->
                    match sink with
                    | None -> Task.FromResult None
                    | Some sink ->
                        task {
                            let! previous = sink.Previous slot token
                            return previous |> Option.map (fun (value, content) -> box value, content)
                        }
              Run =
                fun ctx ->
                    let t = body.Run ctx

                    if t.IsCompletedSuccessfully then
                        Task.FromResult(box t.Result)
                    else
                        task {
                            let! value = t
                            return box value
                        } }
        )

    member internal _.WithLimit(limit: Limit) =
        Node<'T>(name, args, label, deps, isSource, sink, Some limit, body)

/// `let!` and `return!` on `Node<'T>` and `Node<'T>[]` inside `etl { ... }`.
[<AutoOpen>]
module EtlBuilderNode =
    type EtlBuilder with
        member b.Bind(node: Node<'T>, cont: 'T -> Etl<'R>) : Etl<'R> =
            b.Bind(Etl(fun ctx -> ctx.ReadNode<'T> node), cont)

        member b.Bind(nodes: Node<'T>[], cont: 'T[] -> Etl<'R>) : Etl<'R> =
            b.Bind(Etl(fun ctx -> ctx.ReadNodes<'T>(Array.map box nodes)), cont)

        member _.ReturnFrom(node: Node<'T>) : Etl<'T> =
            Etl(fun ctx -> ctx.ReadNode<'T> node)

        member _.ReturnFrom(nodes: Node<'T>[]) : Etl<'T[]> =
            Etl(fun ctx -> ctx.ReadNodes<'T>(Array.map box nodes))

/// One file of a set of files.
type FileEntry =
    {
        /// The path of the file in the set, with `/` between its parts.
        Path: string
        Length: int64
        /// The SHA-256 of the file.
        Content: Hash
    }

/// The manifest of a set of files: entries sorted by path, as JSON.
module internal Manifest =
    let write (stream: Stream) (files: FileEntry[]) : Task =
        use writer = new Utf8JsonWriter(stream)
        writer.WriteStartObject()
        writer.WriteStartArray "files"

        for file in files do
            writer.WriteStartObject()
            writer.WriteString("path", file.Path)
            writer.WriteNumber("length", file.Length)
            writer.WriteString("content", file.Content.Value)
            writer.WriteEndObject()

        writer.WriteEndArray()
        writer.WriteEndObject()
        writer.Flush()
        Task.CompletedTask

    let toBytes (files: FileEntry[]) : byte[] =
        use memory = new MemoryStream()
        write memory files |> ignore
        memory.ToArray()

    let read (store: IStore) (key: string) (token: CancellationToken) : Task<FileEntry[]> =
        task {
            use! stream = store.OpenRead(key, token)
            use! document = JsonDocument.ParseAsync(stream, cancellationToken = token)

            return
                [| for file in document.RootElement.GetProperty("files").EnumerateArray() ->
                       { Path = file.GetProperty("path").GetString()
                         Length = file.GetProperty("length").GetInt64()
                         Content = Hash(file.GetProperty("content").GetString()) } |]
        }

/// The value of a node that makes many files: the files of its manifest.
[<Sealed>]
type FileSet internal (store: IStore, folder: string, files: FileEntry[], isPrevious: bool, prior: (Stamp * byte[]) option) =
    let guardBlobs () =
        if isPrevious then
            invalidOp "A previous FileSet contains manifest metadata only; its files in the store may have been overwritten by a newer build."

    let containsPath (path: string) : bool =
        let mutable lo = 0
        let mutable hi = files.Length - 1
        let mutable found = false

        while lo <= hi && not found do
            let mid = lo + ((hi - lo) >>> 1)
            let cmp = String.CompareOrdinal(files[mid].Path, path)

            if cmp = 0 then found <- true
            elif cmp < 0 then lo <- mid + 1
            else hi <- mid - 1

        found

    member internal _.Prior = prior

    /// The files, in ordinal sequence of their paths.
    member _.Files = files

    /// A file of the set, in the store.
    member _.Blob(path: string) : Blob =
        guardBlobs ()

        if not (containsPath path) then
            invalidArg "path" $"The set of files has no file '{path}'."

        Blob(store, $"{folder}/{path}")

    /// Each file of the set, in the store.
    member _.Blobs: Blob[] =
        guardBlobs ()
        files |> Array.map (fun file -> Blob(store, $"{folder}/{file.Path}"))

/// The files that the code of a node registers while it runs: see `Etl.files`.
[<Sealed>]
type FileSetWriter
    internal
    (
        store: IStore,
        folder: string,
        manifestKey: string,
        getScratch: unit -> string,
        getWorkspace: unit -> string,
        token: CancellationToken,
        touch: unit -> unit
    ) =
    let entries = ConcurrentDictionary<string, FileEntry>()
    let initGate = new SemaphoreSlim(1, 1)
    let mutable knownLoaded = false
    let mutable known: IReadOnlyDictionary<string, FileEntry> = Dictionary<string, FileEntry>()
    let mutable prior: (Stamp * byte[]) option = None
    let mutable started = false
    let mutable scratchPath: string = null

    let scratch () =
        if isNull scratchPath then
            scratchPath <- getScratch ()

        scratchPath

    let isInScratch (file: string) =
        not (isNull scratchPath)
        && file.StartsWith(scratchPath + string Path.DirectorySeparatorChar, StringComparison.Ordinal)

    let ensureKnown () : Task =
        if Volatile.Read(&knownLoaded) then
            Task.CompletedTask
        else
            task {
                do! initGate.WaitAsync token

                try
                    if not knownLoaded then
                        match! Stamp.read store manifestKey token with
                        | Some stamp ->
                            let! last = Manifest.read store manifestKey token
                            let dict = Dictionary<string, FileEntry>(last.Length)

                            for f in last do
                                dict[f.Path] <- f

                            known <- dict
                            prior <- Some(stamp, Manifest.toBytes last)
                        | None -> ()

                        Volatile.Write(&knownLoaded, true)
                finally
                    initGate.Release() |> ignore
            }

    let ensureStarted () : Task =
        if Volatile.Read(&started) then
            Task.CompletedTask
        else
            task {
                do! initGate.WaitAsync token

                try
                    if not started then
                        touch ()
                        do! Stamp.clear store manifestKey token
                        Volatile.Write(&started, true)
                finally
                    initGate.Release() |> ignore
            }

    let checkPath (path: string) : string =
        let path = path.Replace('\\', '/')
        let parts = path.Split '/'

        if path = "" || parts |> Array.exists (fun part -> part = "" || part = "." || part = "..") then
            invalidArg "path" $"'{path}' is not a path in a set of files. Use a path with no start at the root and no '..'."

        path

    let entryOf (path: string) (file: string) : Task<FileEntry> =
        task {
            use stream = File.OpenRead file
            let! bytes = SHA256.HashDataAsync(stream, token).AsTask()

            return
                { Path = path
                  Length = stream.Length
                  Content = Hash(Convert.ToHexStringLower bytes) }
        }

    let registerWithEntry (path: string) (file: string) (entry: FileEntry) : Task<unit> =
        task {
            do! ensureKnown ()
            let key = $"{folder}/{path}"

            let! current =
                match known.TryGetValue path with
                | true, old when old = entry -> store.Exists(key, token)
                | _ -> Task.FromResult false

            if not current then
                do! ensureStarted ()
                do! store.Import(key, file, isInScratch file, token)

            entries[path] <- entry
        }

    /// A new, empty folder of this computer for the tools of the node. The engine removes it after the node.
    member _.Scratch = scratch ()

    /// A folder of this computer that stays between the runs of this node, for a tool that updates a folder.
    member _.Workspace: string =
        let workspace = getWorkspace ()

        if isNull workspace then
            invalidOp "The node has no workspace: the engine has no folder for it. Make the engine with Engine(workFolder = ...)."

        Directory.CreateDirectory workspace |> ignore
        workspace

    /// Puts one file of this computer in the output, under `path`.
    member _.Register(path: string, file: string) : Task<unit> =
        task {
            let path = checkPath path
            let file = Path.GetFullPath file
            let! entry = entryOf path file
            do! registerWithEntry path file entry
        }

    /// Puts each file of a folder in the output, with its path in that folder.
    member writer.RegisterFolder(folder: string, ?pattern: string) : Task<unit> =
        task {
            let root = Path.GetFullPath folder
            let files = Directory.GetFiles(root, defaultArg pattern "*", SearchOption.AllDirectories)
            let options = ParallelOptions(MaxDegreeOfParallelism = min 8 Environment.ProcessorCount, CancellationToken = token)

            do!
                Parallel.ForEachAsync(
                    files,
                    options,
                    Func<string, CancellationToken, ValueTask>(fun file _ ->
                        ValueTask(writer.Register(Path.GetRelativePath(root, file), file) :> Task))
                )
        }

    /// Puts a file that the code writes through a stream in the output, hashing it on the fly without re-reading.
    member _.Write(path: string, write: Stream -> Task) : Task<unit> =
        task {
            let path = checkPath path
            let file = Path.Combine(scratch (), $".fetl-write-{Guid.NewGuid():N}")

            let! hashed =
                task {
                    use stream = File.Create file
                    use hashing = new HashingStream(stream)
                    do! write hashing
                    let length = stream.Length
                    return hashing.Finish() |> Option.map (fun hash -> length, hash)
                }

            let! entry =
                match hashed with
                | Some(length, hash) -> Task.FromResult { Path = path; Length = length; Content = hash }
                | None -> entryOf path file

            do! registerWithEntry path file entry
        }

    member internal _.Folder = folder
    member internal _.Prior = prior

    /// The files that the code registered, in ordinal sequence of their paths.
    member internal _.Entries: FileEntry[] =
        entries.Values |> Seq.toArray |> Array.sortWith (fun a b -> String.CompareOrdinal(a.Path, b.Path))

/// The difference between two sets.
type SetDelta<'T when 'T: comparison> =
    { Added: Set<'T>
      Removed: Set<'T> }

/// The difference between two lists of items that have a key.
type ItemsDelta<'T> =
    { New: 'T[]
      Changed: ('T * 'T)[]
      Gone: 'T[] }

/// Functions that compute a delta from an old value and a new value, for `Etl.changes`.
module Diff =
    let none (_: 'T) (_: 'T) : unit = ()

    let set (old: Set<'T>) (current: Set<'T>) : SetDelta<'T> =
        { Added = current - old
          Removed = old - current }

    let items (old: 'T[]) (current: 'T[]) : SetDelta<'T> = set (Set.ofArray old) (Set.ofArray current)

    let byKey (key: 'T -> 'K) (old: 'T[]) (current: 'T[]) : ItemsDelta<'T> =
        let before = Dictionary<'K, 'T>(old.Length)

        for item in old do
            before[key item] <- item

        let now = HashSet<'K>(current.Length)

        for item in current do
            now.Add(key item) |> ignore

        { New = current |> Array.filter (fun item -> not (before.ContainsKey(key item)))
          Changed =
            current
            |> Array.choose (fun item ->
                match before.TryGetValue(key item) with
                | true, earlier when earlier <> item -> Some(earlier, item)
                | _ -> None)
          Gone = old |> Array.filter (fun item -> not (now.Contains(key item))) }

    let files (old: FileSet) (current: FileSet) : ItemsDelta<FileEntry> =
        byKey _.Path old.Files current.Files

/// The functions that make nodes and interact with the running engine.
module Etl =
    let private checkName (name: string) =
        let valid (c: char) = Char.IsAsciiLetterOrDigit c || "_-./".Contains c
        let parts = if isNull name then [||] else name.Split '/'

        if String.IsNullOrEmpty name
           || not (String.forall valid name)
           || parts |> Array.exists (fun p -> p = "" || p = "." || p = "..")
           || parts[0] = "_fetl" then
            invalidArg "name" $"'{name}' is not a valid node name. Use letters, digits, '_', '-', '.', '/' (not starting with '_fetl', no empty or '.'/'..' segments)."

    let private create (name: string) (args: 'A) (isSource: bool) (sink: Sink<'T> option) (body: Etl<'T>) : Node<'T> =
        checkName name
        let deps = ResizeArray<Node>()
        let seen = HashSet<Hash>()

        let text =
            Hash.canonicalWith
                (fun value ->
                    match value with
                    | :? Node as node when seen.Add node.Id -> deps.Add node
                    | _ -> ())
                args

        if isSource && deps.Exists(fun dep -> not dep.IsSource) then
            invalidArg "args" $"The source '{name}' has a node in its arguments that is not a source."

        let label = Canonical.fileSafe (Canonical.label (box args))
        Node<'T>(name, text, label, deps.ToArray(), isSource, sink, None, body)

    /// A node that keeps its value in a sink.
    let node (name: string) (args: 'A) (sink: Sink<'T>) (body: Etl<'T>) : Node<'T> = create name args false (Some sink) body

    /// A node with no sink: its value lives in memory for the duration of the run.
    let calc (name: string) (args: 'A) (body: Etl<'T>) : Node<'T> = create name args false None body

    /// A node for external data probed once per run.
    let source (name: string) (args: 'A) (body: Etl<'T>) : Node<'T> = create name args true None body

    /// One node for each item of a list known only at run time.
    let forEach (name: string) (items: Node<'I[]>) (make: 'I -> Node<'T>) : Node<'T[]> =
        calc name items (etl {
            let! values = items
            return! Array.map make values
        })

    /// Applies a shared concurrency limit to a node. The limit is not part of the node id.
    let limit (limit: Limit) (node: Node<'T>) : Node<'T> = node.WithLimit limit

    /// Performs a typed plug-in effect answered by `Engine.Handle` or `Engine.HandleRead`.
    let perform (effect: #IEffect<'R>) : Etl<'R> = Etl(fun ctx -> ctx.Perform effect)

    /// The cancellation token of the run.
    let cancellationToken: Etl<CancellationToken> =
        Etl(fun ctx ->
            ctx.CheckActive()
            Task.FromResult ctx.Token)

    /// The slot of the running node. Asking for it marks the output as touched (no cutoff after this point).
    let slot: Etl<Slot> =
        Etl(fun ctx ->
            ctx.Touch()
            Task.FromResult ctx.Slot)

    /// The scratch folder of the running node, deleted when the node finishes.
    let scratch: Etl<string> = Etl(fun ctx -> Task.FromResult(ctx.Scratch()))

    /// The persistent workspace folder of the running node.
    let workspace: Etl<string> =
        Etl(fun ctx ->
            let path = ctx.Workspace()

            if isNull path then
                invalidOp "The node has no workspace: the engine has no folder for it. Make the engine with Engine(workFolder = ...)."

            Directory.CreateDirectory path |> ignore
            Task.FromResult path)

    /// A parameter of the run, as a source. Set its value with `Engine.Set`.
    let param<'T> (name: string) : Node<'T> = source name () (Etl(fun ctx -> Task.FromResult(ctx.Param<'T> name)))

    /// Reads `node` as its change since the last build of the running node (`Same`, `Delta`, or `Whole`).
    let changes (differ: 'T -> 'T -> 'D) (node: Node<'T>) : Etl<Change<'T, 'D>> =
        Etl(fun ctx -> ctx.Changes(node, differ))

    /// The last output of the running node, or `None` when its sink has no complete output.
    let previous<'T> : Etl<'T option> = Etl(fun ctx -> ctx.Previous<'T>())

    /// A node that writes its file directly via `Blob.Write` or `Blob.WriteFile`.
    let file (name: string) (args: 'A) (store: IStore) (ext: string) (write: Blob -> Etl<unit>) : Node<Blob> =
        let sink =
            { Stamp = fun slot token -> Stamp.read store (slot.Path ext) token
              Save =
                fun slot trace (out: Blob) token ->
                    task {
                        match out.Content with
                        | None -> return invalidOp $"The code of the node '{slot.Name}' did not write its file {out.Uri}."
                        | Some content ->
                            do! Stamp.write store out.Key { Trace = trace; Content = content } token
                            return out, content
                    }
              Load = fun slot _ -> Task.FromResult(Blob(store, slot.Path ext))
              Previous = Sink.noPrevious }

        node name args sink (etl {
            let! out =
                Etl(fun ctx ->
                    ctx.CheckActive()
                    let key = ctx.Slot.Path ext

                    let blob =
                        Blob(
                            store,
                            key,
                            ctx.Token,
                            fun ct ->
                                ctx.Touch()
                                Stamp.clear store key ct :> Task
                        )

                    Task.FromResult blob)

            do! write out
            return out
        })

    /// A node whose output is a set of files tracked by a manifest.
    let files (name: string) (args: 'A) (store: IStore) (write: FileSetWriter -> Etl<unit>) : Node<FileSet> =
        let manifest (slot: Slot) = slot.Path "files.json"
        let previous (slot: Slot) = slot.Path "files.previous.json"

        let sink =
            { Stamp = fun slot token -> Stamp.read store (manifest slot) token
              Save =
                fun slot trace (set: FileSet) token ->
                    task {
                        let bytes = Manifest.toBytes set.Files
                        let content = Hash.ofBytes bytes

                        let! prior =
                            match set.Prior with
                            | Some _ as existing -> Task.FromResult existing
                            | None ->
                                task {
                                    match! Stamp.read store (manifest slot) token with
                                    | Some stamp ->
                                        let! entries = Manifest.read store (manifest slot) token
                                        return Some(stamp, Manifest.toBytes entries)
                                    | None -> return None
                                }

                        match prior with
                        | Some(oldStamp, oldBytes) when oldStamp.Content <> content ->
                            do! Stamp.clear store (previous slot) token
                            let! _ = store.Write(previous slot, (fun s ct -> s.WriteAsync(oldBytes, 0, oldBytes.Length, ct)), token)
                            do! Stamp.write store (previous slot) oldStamp token
                        | _ -> ()

                        let! written = store.Write(manifest slot, (fun s ct -> s.WriteAsync(bytes, 0, bytes.Length, ct)), token)
                        do! Stamp.write store (manifest slot) { Trace = trace; Content = written } token
                        return set, written
                    }
              Load =
                fun slot token ->
                    task {
                        let! files = Manifest.read store (manifest slot) token
                        return FileSet(store, slot.Key, files, false, None)
                    }
              Previous =
                fun slot token ->
                    task {
                        match! Stamp.read store (previous slot) token with
                        | None -> return None
                        | Some stamp ->
                            let! files = Manifest.read store (previous slot) token
                            return Some(FileSet(store, slot.Key, files, true, None), stamp.Content)
                    } }

        node name args sink (etl {
            let! out =
                Etl(fun ctx ->
                    ctx.CheckActive()
                    let slot = ctx.Slot
                    Task.FromResult(FileSetWriter(store, slot.Key, manifest slot, ctx.Scratch, ctx.Workspace, ctx.Token, ctx.Touch)))

            do! write out
            return FileSet(store, out.Folder, out.Entries, false, out.Prior)
        })

/// The data of a file that changes when the file changes.
type FileStamp =
    { Path: string
      Length: int64
      Modified: DateTime }

/// The content of a file, as a hash.
type FileContent = { Path: string; Content: Hash }

/// The data of a folder that changes when a file in it is new, renamed, changed, or removed.
type FolderStamp =
    { Path: string
      Files: int
      Length: int64
      Modified: DateTime
      /// Hash over sorted `(relativePath, length, lastWriteTimeUtc)` so renames and same-size replacements invalidate.
      Digest: Hash }

/// Sources for local files, folders, and time triggers.
module Source =
    /// A file identified by its size and last-write time (no content read).
    let file (path: string) : Node<FileStamp> =
        let path = Path.GetFullPath path

        Etl.source "file" path (etl {
            let info = FileInfo path

            if not info.Exists then
                raise (FileNotFoundException("The file of a source does not exist.", path))

            return
                ({ Path = path
                   Length = info.Length
                   Modified = info.LastWriteTimeUtc }
                : FileStamp)
        })

    /// A source whose value is unique per engine run.
    let eachRun: Node<Guid> = Etl.source "each-run" () (etl { return Guid.NewGuid() })

    /// A source whose value changes once per UTC period.
    let every (period: TimeSpan) : Node<DateTime> =
        Etl.source "every" period (etl {
            return DateTime(DateTime.UtcNow.Ticks / period.Ticks * period.Ticks, DateTimeKind.Utc)
        })

    /// A file identified by its SHA-256 content hash.
    let fileContent (path: string) : Node<FileContent> =
        let path = Path.GetFullPath path

        Etl.source "file-content" path (etl {
            let! token = Etl.cancellationToken
            use stream = File.OpenRead path
            let! (bytes: byte[]) = SHA256.HashDataAsync(stream, token).AsTask()
            return ({ Path = path; Content = Hash(Convert.ToHexStringLower bytes) }: FileContent)
        })

/// Sources with optional arguments.
[<AbstractClass; Sealed>]
type Source =
    /// A folder identified by its file count, total size, newest write time, and deterministic file-metadata digest.
    static member folder(path: string, ?pattern: string) : Node<FolderStamp> =
        let path = Path.GetFullPath path
        let pattern = defaultArg pattern "*"

        Etl.source "folder" (path, pattern) (etl {
            let info = DirectoryInfo path

            if not info.Exists then
                raise (DirectoryNotFoundException $"The folder of a source does not exist: {path}")

            let files =
                info.GetFiles(pattern, SearchOption.AllDirectories)
                |> Array.map (fun f -> Path.GetRelativePath(path, f.FullName).Replace('\\', '/'), f.Length, f.LastWriteTimeUtc)
                |> Array.sortWith (fun (a, _, _) (b, _, _) -> String.CompareOrdinal(a, b))

            let sb = StringBuilder()
            let mutable total = 0L
            let mutable newest = DateTime.MinValue

            for rel, len, mtime in files do
                total <- total + len
                if mtime > newest then newest <- mtime

                sb
                    .Append(rel)
                    .Append('\000')
                    .Append(len.ToString(System.Globalization.CultureInfo.InvariantCulture))
                    .Append('\000')
                    .Append(mtime.Ticks.ToString(System.Globalization.CultureInfo.InvariantCulture))
                    .Append('\n')
                |> ignore

            return
                { Path = path
                  Files = files.Length
                  Length = total
                  Modified = newest
                  Digest = Hash.ofText (sb.ToString()) }
        })
