namespace FeTL

open System
open System.Collections.Generic
open System.IO
open System.Runtime.CompilerServices
open System.Runtime.ExceptionServices
open System.Security.Cryptography
open System.Text.Json
open System.Threading
open System.Threading.Tasks
open Microsoft.FSharp.Core.CompilerServices
open EffectfulCode

/// The place of the output of a node. A sink makes a file name or a table name from it.
/// The slot of a node is constant: new data in a source does not change it.
type Slot =
    {
        /// The name of the node, for example `prices/daily`.
        Name: string
        /// The short text of the arguments of the node, for a person. It can be empty.
        Label: string
        /// The id of the node.
        Id: Hash
    }

    /// The key of this output with no extension: `name/label-0123456789abcdef`. It is the folder of an output
    /// that is many files.
    member slot.Key: string =
        if slot.Label = "" then
            $"{slot.Name}/{slot.Id.Short}"
        else
            $"{slot.Name}/{slot.Label}-{slot.Id.Short}"

    /// The key of a file for this output: `name/label-0123456789abcdef.ext`.
    member slot.Path(ext: string) : string = $"{slot.Key}.{ext}"

    /// An identifier for this output, for example the name of a table: `prices_daily_0123456789abcdef`.
    member slot.Ident: string =
        let name = slot.Name |> String.map (fun c -> if Char.IsAsciiLetterOrDigit c then c else '_')
        $"{name}_{slot.Id.Short}"

/// Plug point: where a node keeps its output, and how. `Sink.file` is the sink for a file in a store.
/// A table of a database is a different sink.
type Sink<'T> =
    {
        /// The stamp of the output of the slot, or nothing when the sink has no complete output.
        /// The code of the node does not run to its end when the reads of the stamp get the same content in this run.
        Stamp: Slot -> Task<Stamp option>
        /// Keeps the result of the code of the node, with the trace of the build: what the result is made from.
        /// The results are the value that the other nodes get, and the hash of the content of the output.
        /// Equal outputs must have equal hashes: the nodes after this node then do not run again. A sink that
        /// cannot make such a hash gives a new hash each time.
        /// `Save` must make the old stamp not valid before it changes the output.
        Save: Slot -> Trace -> 'T -> Task<'T * Hash>
        /// The value of an output that has a stamp.
        Load: Slot -> Task<'T>
        /// The version of the output before the current one, with its content hash, or nothing when the sink
        /// does not keep it: see `Sink.noPrevious`. `Etl.changes` makes a delta only from this version.
        Previous: Slot -> Task<('T * Hash) option>
    }

module Sink =
    /// `Previous` of a sink that keeps only the current version.
    let noPrevious (_: Slot) : Task<('T * Hash) option> = Task.FromResult None

    let private files (store: IStore) (codec: Codec<'T>) (keep: bool) : Sink<'T> =
        let load (key: string) : Task<'T> =
            task {
                use! stream = store.OpenRead key
                return! codec.Read stream
            }

        let previousKey (slot: Slot) = slot.Path("previous." + codec.Ext)

        { Stamp = fun slot -> Stamp.read store (slot.Path codec.Ext)
          Save =
            fun slot trace value ->
                task {
                    let key = slot.Path codec.Ext

                    if keep then
                        do! Stamp.keep store key (previousKey slot)

                    do! Stamp.clear store key
                    let! content = store.Write(key, (fun stream -> codec.Write stream value))
                    do! Stamp.write store key { Trace = trace; Content = content }
                    return value, content
                }
          Load = fun slot -> load (slot.Path codec.Ext)
          Previous =
            fun slot ->
                if not keep then
                    noPrevious slot
                else
                    task {
                        match! Stamp.read store (previousKey slot) with
                        | None -> return None
                        | Some stamp ->
                            let! value = load (previousKey slot)
                            return Some(value, stamp.Content)
                    } }

    /// The sink of a value that a codec writes to a file of a store.
    let file (store: IStore) (codec: Codec<'T>) : Sink<'T> = files store codec false

    /// The same sink, which also keeps the version before the current one: a second file with `previous` before
    /// its extension. `Etl.changes` then gives the difference between the two versions. For a value that is a
    /// collection, for example a set of names.
    let fileWithPrevious (store: IStore) (codec: Codec<'T>) : Sink<'T> = files store codec true

/// The code of a node, as a value: the result of `etl { ... }`.
// The code is a field of a value, thus it runs in the dynamic mode of EffectfulCode (`deferDynamic`), with no
// state machine of the compiler. A node does work on files: the speed of the dynamic mode is sufficient.
type Etl<'T> = { Code: EffectfulCode<'T> }

/// What the engine does for a node. The functions have no type parameter: the engine runs nodes of each type.
type internal NodeOps =
    { Stamp: Slot -> Task<Stamp option>
      Load: Slot -> Task<obj>
      Save: Slot -> Trace -> obj -> Task<obj * Hash>
      Previous: Slot -> Task<(obj * Hash) option>
      Start: IFrameContext -> Frame }

/// A second limit for the nodes that share it, for example the nodes that open a large store. `places` is the
/// largest number of these nodes whose code runs at the same time. Give the limit to a node with `Etl.limit`.
/// The places are for the limit: two engines share them.
[<Sealed>]
type Limit(places: int) =
    do
        if places < 1 then
            invalidArg "places" "A limit must have one place or more."

    // Code that waits for a place uses no thread.
    let gate = new SemaphoreSlim(places)

    /// The largest number of nodes of this limit whose code runs at the same time.
    member _.Places = places

    member internal _.Gate = gate

/// One step of a pipeline: a name, arguments and code. See `Node<'T>`.
[<AbstractClass>]
type Node internal (name: string, args: string, label: string, deps: Node[], isSource: bool, isStored: bool, limit: Limit option, ops: NodeOps) =
    // The canonical text of the arguments has the id of each node in them. Thus the id changes when the name or
    // an argument of this node changes, or those of a node before it. The "1" is the place of the version of the
    // code in version 0.1.0: it stays, and the ids of that version stay the same.
    let id = Hash.ofText $"fetl-1|{name}|1|{args}"

    member _.Name = name

    /// The canonical text of the arguments.
    member _.Args = args

    /// The short text of the arguments, for a file name.
    member _.Label = label

    /// The nodes in the arguments. The engine makes them current before the code of the node, at the same time:
    /// they are the first reads of the node, also when the code does not get their value.
    member _.Deps = deps

    /// The hash of the name and the arguments: what the node is, and the name of its output.
    /// The data of a source is not a part of it.
    member _.Id = id

    /// The place of the output of the node.
    member _.Slot: Slot = { Name = name; Label = label; Id = id }

    /// True for a node that the engine runs in each run. The hash of its value is its content hash.
    member _.IsSource = isSource

    /// True for a node with a sink.
    member _.IsStored = isStored

    /// The limit of the node, if it has one: see `Etl.limit`.
    member internal _.Limit = limit

    member internal _.Ops = ops

    override _.ToString() = if label = "" then name else $"{name}({label})"

    interface IHashable with
        member _.HashText = "node:" + id.Value

/// A node whose value has the type 'T. Make one with `Etl.node`, `Etl.file`, `Etl.files`, `Etl.calc`,
/// `Etl.source` or `Etl.param`. Code can make a node while it runs: the node of an item of a list, the node of
/// the next level of a recursion.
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
                fun slot ->
                    match sink with
                    | Some sink -> sink.Stamp slot
                    | None -> Task.FromResult None
              Load =
                fun slot ->
                    task {
                        let! value = sink.Value.Load slot
                        return box value
                    }
              Save =
                fun slot trace value ->
                    task {
                        let! saved, content = sink.Value.Save slot trace (unbox<'T> value)
                        return box saved, content
                    }
              Previous =
                fun slot ->
                    match sink with
                    | None -> Task.FromResult None
                    | Some sink ->
                        task {
                            let! previous = sink.Previous slot
                            return previous |> Option.map (fun (value, content) -> box value, content)
                        }
              // The code is a value, thus it runs in the dynamic mode of EffectfulCode.
              Start = fun context -> deferDynamic context body.Code }
        )

    member internal _.WithLimit(limit: Limit) =
        Node<'T>(name, args, label, deps, isSource, sink, Some limit, body)

/// The effects that the engine answers. Code makes them through `etl { }` and the functions of `Etl`.
[<RequireQualifiedAccess>]
type Effect =
    /// The value of a node.
    | Need of Node
    /// The values of nodes, as one value that `pack` makes.
    | NeedAll of Node[] * pack: (obj[] -> obj)
    /// The result of a task.
    | Await of Task<obj>
    /// The result of a task that the function starts with the cancellation token of the run.
    | Start of (CancellationToken -> Task<obj>)
    /// The slot of the node that runs. Code that asks for it writes its output itself, thus the engine does not
    /// stop the code after this effect.
    | Slot
    /// The scratch folder of the node that runs: a new folder, which the engine removes after the node.
    | Scratch
    /// The path of the workspace of the node that runs, or null when the engine has no folder for workspaces.
    | Workspace
    /// The value of a parameter of the run. Only the node of the parameter can ask for it.
    | Param of name: string
    /// The change of the value of a node since the last build of the node that runs: see `Etl.changes`. The
    /// functions make the answer for a value that is the same, for all of the value now, and for the value of
    /// the last build with the value now.
    | Changes of Node * same: obj * whole: (obj -> obj) * delta: (obj -> obj -> obj)
    /// The last output of the node that runs, as the result of `some`, or null: see `Etl.previous`.
    | Previous of some: (obj -> obj)
    /// The slot of the node that runs, with a function that tells the engine that the output changes now. For
    /// code that gives the function to the value that writes the output.
    | Place

/// Conversions for `EtlBuilder`. They are public because the members of the builder are `inline`.
module Boxed =
    let ofTask (source: Task<'T>) : Task<obj> =
        task {
            let! value = source
            return box value
        }

    /// For each value that `task { }` can wait for: `Task`, `ValueTask`, `ValueTask<'T>` and others.
    // Not `task { let! value = source ... }`: there the compiler selects the member for `Task<'T>`, and the
    // function then accepts only that type.
    let inline ofAwaitable< ^Awaitable, 'T, ^Awaiter
        when ^Awaitable: (member GetAwaiter: unit -> ^Awaiter)
        and ^Awaiter :> ICriticalNotifyCompletion
        and ^Awaiter: (member get_IsCompleted: unit -> bool)
        and ^Awaiter: (member GetResult: unit -> 'T)>
        (source: ^Awaitable)
        : Task<obj> =
        let awaiter = (^Awaitable: (member GetAwaiter: unit -> ^Awaiter) source)
        let completion = TaskCompletionSource<obj>()

        let finish () =
            try
                completion.SetResult(box (^Awaiter: (member GetResult: unit -> 'T) awaiter))
            with cause ->
                completion.SetException cause

        if (^Awaiter: (member get_IsCompleted: unit -> bool) awaiter) then
            finish ()
        else
            (awaiter :> ICriticalNotifyCompletion).UnsafeOnCompleted(Action finish)

        completion.Task

    /// The computation starts with the cancellation token of the run, as it does in `async { }`.
    let ofAsync (computation: Async<'T>) : CancellationToken -> Task<obj> =
        fun token -> ofTask (Async.StartAsTask(computation, cancellationToken = token))

    let toArray<'T> (values: obj[]) : obj = box (Array.map unbox<'T> values)

    let nodes (nodes: Node<'T>[]) : Node[] = Array.map (fun node -> node :> Node) nodes

/// The builder of `etl { ... }`. In the code, `let!` gets:
/// - the value of a node, or the values of an array of nodes;
/// - the result of a `Task<'T>`, of an `Async<'T>`, and of each value that `task { }` can wait for (`Task`,
///   `ValueTask`, `ValueTask<'T>`);
/// - the result of other code (`Etl<'T>`).
/// `for` gets the items of a sequence or of an `IAsyncEnumerable<'T>`.
// Each member is `inline`, as for `CodeBuilder`. `Yield` has no check of the type of the answer, thus each
// member here gives the type: the type of the node, or the type of the task.
type EtlBuilder() =
    inherit CodeBuilder()

    member inline b.Bind(node: Node<'T>, cont: 'T -> EffectfulCode<'R>) : EffectfulCode<'R> =
        (b :> CodeBuilder).Bind((b.Yield(Effect.Need node): EffectfulCode<'T>), cont)

    member inline b.Bind(nodes: Node<'T>[], cont: 'T[] -> EffectfulCode<'R>) : EffectfulCode<'R> =
        (b :> CodeBuilder)
            .Bind((b.Yield(Effect.NeedAll(Boxed.nodes nodes, Boxed.toArray<'T>)): EffectfulCode<'T[]>), cont)

    member inline b.Bind(source: Task<'T>, cont: 'T -> EffectfulCode<'R>) : EffectfulCode<'R> =
        (b :> CodeBuilder).Bind((b.Yield(Effect.Await(Boxed.ofTask source)): EffectfulCode<'T>), cont)

    member inline b.Bind(computation: Async<'T>, cont: 'T -> EffectfulCode<'R>) : EffectfulCode<'R> =
        (b :> CodeBuilder).Bind((b.Yield(Effect.Start(Boxed.ofAsync computation)): EffectfulCode<'T>), cont)

    member inline b.Bind(code: Etl<'T>, cont: 'T -> EffectfulCode<'R>) : EffectfulCode<'R> =
        (b :> CodeBuilder).Bind(code.Code, cont)

    member inline b.ReturnFrom(node: Node<'T>) : EffectfulCode<'T> = b.Yield(Effect.Need node)

    member inline b.ReturnFrom(source: Task<'T>) : EffectfulCode<'T> = b.Yield(Effect.Await(Boxed.ofTask source))

    member inline b.ReturnFrom(computation: Async<'T>) : EffectfulCode<'T> =
        b.Yield(Effect.Start(Boxed.ofAsync computation))

    member inline _.ReturnFrom(code: Etl<'T>) : EffectfulCode<'T> = code.Code

    member inline _.Run(code: EffectfulCode<'T>) : Etl<'T> = { Code = code }

/// `let!` for each value that `task { }` can wait for, with the same conditions on the type as in FSharp.Core.
// An extension, in a module before the other modules of the builder: the compiler then prefers the members of the
// builder. With a member for `Task` in the builder, the compiler did not know the type of the result of a
// `Task<'T>` when it looked at the code after the `let!`.
[<AutoOpen>]
module EtlBuilderAwaitable =
    type EtlBuilder with
        [<NoEagerConstraintApplication>]
        member inline b.Bind< ^Awaitable, 'T, 'R, ^Awaiter
            when ^Awaitable: (member GetAwaiter: unit -> ^Awaiter)
            and ^Awaiter :> ICriticalNotifyCompletion
            and ^Awaiter: (member get_IsCompleted: unit -> bool)
            and ^Awaiter: (member GetResult: unit -> 'T)>
            (source: ^Awaitable, cont: 'T -> EffectfulCode<'R>)
            : EffectfulCode<'R> =
            (b :> CodeBuilder).Bind((b.Yield(Effect.Await(Boxed.ofAwaitable source)): EffectfulCode<'T>), cont)

        [<NoEagerConstraintApplication>]
        member inline b.ReturnFrom< ^Awaitable, 'T, ^Awaiter
            when ^Awaitable: (member GetAwaiter: unit -> ^Awaiter)
            and ^Awaiter :> ICriticalNotifyCompletion
            and ^Awaiter: (member get_IsCompleted: unit -> bool)
            and ^Awaiter: (member GetResult: unit -> 'T)>
            (source: ^Awaitable)
            : EffectfulCode<'T> =
            b.Yield(Effect.Await(Boxed.ofAwaitable source))

[<AutoOpen>]
module EtlBuilder =
    /// The code of a node: see `EtlBuilder`.
    let etl = EtlBuilder()

    /// The cancellation token of the run.
    let internal runToken: Etl<CancellationToken> =
        { Code = etl.Yield(Effect.Start(fun token -> Task.FromResult(box token))) }

    /// Runs `body` for each item of an asynchronous sequence. The enumerator gets the cancellation token of the run.
    let forEachAsync (source: IAsyncEnumerable<'T>) (body: 'T -> Etl<unit>) : Etl<unit> =
        etl {
            let! token = runToken
            let enumerator = source.GetAsyncEnumerator token
            // `finally` cannot wait for a task, thus the code keeps the failure until the enumerator is released.
            let failure = ref (null: exn)

            try
                let more = ref true

                while more.Value do
                    let! next = enumerator.MoveNextAsync()

                    if next then
                        do! body enumerator.Current
                    else
                        more.Value <- false
            with cause ->
                failure.Value <- cause

            do! enumerator.DisposeAsync()

            if not (isNull failure.Value) then
                ExceptionDispatchInfo.Throw failure.Value
        }

    type EtlBuilder with
        member inline _.For(source: IAsyncEnumerable<'T>, body: 'T -> EffectfulCode<unit>) : EffectfulCode<unit> =
            (forEachAsync source (fun item -> { Code = body item })).Code

/// One file of a set of files.
type FileEntry =
    {
        /// The path of the file in the set, with `/` between its parts.
        Path: string
        Length: int64
        /// The SHA-256 of the file.
        Content: Hash
    }

/// The manifest of a set of files: the entries in the sequence of their paths, as JSON. It has no time, thus
/// equal sets have equal manifests.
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

    let read (store: IStore) (key: string) : Task<FileEntry[]> =
        task {
            use! stream = store.OpenRead key
            use! document = JsonDocument.ParseAsync stream

            return
                [| for file in document.RootElement.GetProperty("files").EnumerateArray() ->
                       { Path = file.GetProperty("path").GetString()
                         Length = file.GetProperty("length").GetInt64()
                         Content = Hash(file.GetProperty("content").GetString()) } |]
        }

/// The value of a node that makes many files: the files of its manifest.
[<Sealed>]
type FileSet internal (store: IStore, folder: string, files: FileEntry[]) =
    /// The files, in the sequence of their paths.
    member _.Files = files

    /// A file of the set, in the store.
    member _.Blob(path: string) : Blob =
        if not (files |> Array.exists (fun file -> file.Path = path)) then
            invalidArg "path" $"The set of files has no file '{path}'."

        Blob(store, $"{folder}/{path}")

    /// Each file of the set, in the store. A file of an older build can be in the folder of the store: give a tool
    /// these files, not the folder.
    member set.Blobs: Blob[] = files |> Array.map (fun file -> Blob(store, $"{folder}/{file.Path}"))

/// The files that the code of a node registers while it runs: see `Etl.files`.
[<Sealed>]
type FileSetWriter
    internal
    (
        store: IStore,
        folder: string,
        last: IReadOnlyDictionary<string, FileEntry>,
        scratch: string,
        workspace: string,
        token: CancellationToken,
        before: unit -> Task
    ) =
    let entries = System.Collections.Concurrent.ConcurrentDictionary<string, FileEntry>()
    // One time, before the first change of the output: `Register` can run on many threads.
    let first = lazy (before ())
    let scratchRoot = scratch + string Path.DirectorySeparatorChar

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

    /// A new, empty folder of this computer for the tools of the node. The engine removes it after the node.
    member _.Scratch = scratch

    /// A folder of this computer that stays between the runs of this node, for a tool that updates a folder.
    /// FeTL does not trust its content: each run makes the hash of each file that the code registers.
    member _.Workspace: string =
        if isNull workspace then
            invalidOp "The node has no workspace: the engine has no folder for it. Make the engine with Engine(workFolder = ...)."

        Directory.CreateDirectory workspace |> ignore
        workspace

    /// Puts one file of this computer in the output, under `path`. The file is read one time for its hash. It
    /// goes to the store only if the last output of the node does not have the same file under the same path.
    /// A file of the scratch folder is moved, and a different file is copied.
    member _.Register(path: string, file: string) : Task<unit> =
        task {
            let path = checkPath path
            let file = Path.GetFullPath file
            let! entry = entryOf path file
            let key = $"{folder}/{path}"

            let! current =
                match last.TryGetValue path with
                | true, old when old = entry -> store.Exists key
                | _ -> Task.FromResult false

            if not current then
                do! first.Value
                do! store.Import(key, file, file.StartsWith(scratchRoot, StringComparison.Ordinal))

            entries[path] <- entry
        }

    /// Puts each file of a folder in the output, with its path in that folder. `pattern` selects files by their
    /// name, for example `*.png`.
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

    /// Puts a file that the code writes through a stream in the output. The stream is a file of the scratch
    /// folder, which then goes to the output as with `Register`.
    member writer.Write(path: string, write: Stream -> Task) : Task<unit> =
        task {
            let file = Path.Combine(scratch, $".fetl-write-{Guid.NewGuid():N}")

            do!
                task {
                    use stream = File.Create file
                    do! write stream
                }

            do! writer.Register(path, file)
        }

    /// Before the manifest changes: the output can change with no new file, for example when a file is gone.
    member internal _.Begin() : Task = first.Value

    /// The files that the code registered, in the sequence of their paths.
    member internal _.Entries: FileEntry[] =
        entries.Values |> Seq.toArray |> Array.sortWith (fun a b -> String.CompareOrdinal(a.Path, b.Path))

/// The change of the value of a node since the last build of the node that reads it: see `Etl.changes`.
type Change<'T, 'D> =
    /// The value is the same as in the last build.
    | Same
    /// The difference between the value of the last build and the value now.
    | Delta of 'D
    /// All of the value now. No difference is known: the node that reads has no complete output, or the sink
    /// of the value does not have the version of the last build.
    | Whole of 'T

/// The difference between two sets.
type SetDelta<'T when 'T: comparison> =
    {
        /// The items that are only in the new set.
        Added: Set<'T>
        /// The items that are only in the old set.
        Removed: Set<'T>
    }

/// The difference between two lists of items that have a key.
type ItemsDelta<'T> =
    {
        /// The items whose key is only in the new list.
        New: 'T[]
        /// The items whose key is in the two lists, and that are different: the old item and the new item.
        Changed: ('T * 'T)[]
        /// The items whose key is only in the old list.
        Gone: 'T[]
    }

/// The functions that make a difference from an old value and a new value, for `Etl.changes`. A different
/// function with the same parameters does the same work for a different type.
module Diff =
    /// No difference: for a value that is new as a whole when it changes, for example a file. `Etl.changes` then
    /// gives `Same` or `Whole`, from the two content hashes only.
    let none (_: 'T) (_: 'T) : unit = ()

    /// The difference between two sets.
    let set (old: Set<'T>) (current: Set<'T>) : SetDelta<'T> =
        { Added = current - old
          Removed = old - current }

    /// The difference between two arrays, as sets: the sequence of the items and an item that is there two times
    /// make no difference.
    let items (old: 'T[]) (current: 'T[]) : SetDelta<'T> = set (Set.ofArray old) (Set.ofArray current)

    /// The difference between two arrays of items that have a key, for example the rows of a table. The results
    /// are in the sequence of the arrays.
    let byKey (key: 'T -> 'K) (old: 'T[]) (current: 'T[]) : ItemsDelta<'T> =
        let before = Dictionary<'K, 'T>()

        for item in old do
            before[key item] <- item

        let now = HashSet<'K>(Seq.map key current)

        { New = current |> Array.filter (fun item -> not (before.ContainsKey(key item)))
          Changed =
            current
            |> Array.choose (fun item ->
                match before.TryGetValue(key item) with
                | true, earlier when earlier <> item -> Some(earlier, item)
                | _ -> None)
          Gone = old |> Array.filter (fun item -> not (now.Contains(key item))) }

    /// The difference between two sets of files, from their manifests: a file is different when its length or
    /// the hash of its content is different. The store can have no file of the old set any more.
    let files (old: FileSet) (current: FileSet) : ItemsDelta<FileEntry> =
        byKey (fun (file: FileEntry) -> file.Path) old.Files current.Files

/// The functions that make nodes.
module Etl =
    let private checkName (name: string) =
        let valid (c: char) = Char.IsAsciiLetterOrDigit c || "_-./".Contains c

        if String.IsNullOrEmpty name
           || not (String.forall valid name)
           || name.StartsWith '/'
           || name.Contains ".." then
            invalidArg "name" $"'{name}' is not a name of a node. Use letters, digits, '_', '-', '.' and '/'."

    let private create (name: string) (args: 'A) (isSource: bool) (sink: Sink<'T> option) (body: Etl<'T>) : Node<'T> =
        checkName name
        let deps = ResizeArray<Node>()

        let text =
            Hash.canonicalWith
                (fun value ->
                    match value with
                    | :? Node as node when not (deps.Exists(fun dep -> dep.Id = node.Id)) -> deps.Add node
                    | _ -> ())
                args

        // The content hash of a source must not need the code of a stored node: a plan runs the sources.
        if isSource && deps.Exists(fun dep -> not dep.IsSource) then
            invalidArg "args" $"The source '{name}' has a node in its arguments that is not a source."

        let label = Canonical.fileSafe (Canonical.label (box args))
        Node<'T>(name, text, label, deps.ToArray(), isSource, sink, None, body)

    /// A node that keeps its value in a sink. `args` is what the node is: its parameters, and the nodes that it
    /// is always made from. `body` can get the value of each node, also of a node that it makes while it runs.
    /// The engine keeps the trace of a build with the output: each node that the build read, with the hash of
    /// the content that it got. In a later run, the engine runs `body` to its end only when a read of the trace
    /// gets a different content, or when the sink has no output.
    /// - When the trace has only the nodes in `args`, the engine does not start `body` for the check.
    /// - If not, the engine runs `body` to its last read, and stops it there when each read got the same content.
    ///   Thus the code before the last read must be small, and must use only the arguments and the values that
    ///   it read. Put the work after the last read.
    let node (name: string) (args: 'A) (sink: Sink<'T>) (body: Etl<'T>) : Node<'T> = create name args false (Some sink) body

    /// A node with no sink: its value is in the memory of the run. The engine runs `body` one time in each run
    /// that reads the node. Its content changes when the content of a node that it read changes. For small work
    /// between nodes.
    let calc (name: string) (args: 'A) (body: Etl<'T>) : Node<'T> = create name args false None body

    /// A node for data that the pipeline does not make: a file, a table, a list of the objects of a bucket.
    /// The engine runs `body` in each run. `body` gives a small value that is different when the data is different,
    /// for example a path with a size and a time. The hash of that value is the content hash of the source.
    let source (name: string) (args: 'A) (body: Etl<'T>) : Node<'T> = create name args true None body

    /// One node for each item of a list that is known only at run time. `make` gives the node of an item: put the
    /// item in the arguments of that node. A new item then builds only its node. The value is the values of those
    /// nodes, in the sequence of the items.
    let forEach (name: string) (items: Node<'I[]>) (make: 'I -> Node<'T>) : Node<'T[]> =
        calc name items (etl {
            let! values = items
            let! results = Array.map make values
            return results
        })

    /// The same node with a second limit, for example for the nodes that open a large store. The node holds a
    /// place of the limit while its code and its sink run, also while its code waits for a task. It gives the
    /// place back while it waits for the value of a different node. The limit is not a part of the id. A node has
    /// one limit: a second `Etl.limit` replaces the first.
    let limit (limit: Limit) (node: Node<'T>) : Node<'T> = node.WithLimit limit

    /// Makes an effect that the engine does not know. A handler of the engine answers it: `Engine.Handle`, or
    /// `Engine.HandleRead` for an answer that the output is made from.
    /// Give the type of the answer: `let query (sql: string) : Etl<int64> = Etl.perform (Query sql)`.
    let perform (effect: 'E) : Etl<'R> = { Code = etl.Yield effect }

    /// The cancellation token of the run: `let! token = Etl.cancellationToken`. Give it to each call that
    /// accepts one. The token is the one that the engine got, and it is not cancelled when the engine got none.
    let cancellationToken: Etl<CancellationToken> = runToken

    /// The slot of the node that runs: for code that writes its output itself. Ask for it after the last read of
    /// a node: the engine does not stop the code after it, also when each read got the same content.
    let slot: Etl<Slot> = perform Effect.Slot

    /// The scratch folder of the node that runs: a new, empty folder of this computer. The engine removes it
    /// after the code of the node.
    let scratch: Etl<string> = perform Effect.Scratch

    /// The workspace of the node that runs: a folder of this computer that stays between the runs of the node.
    let workspace: Etl<string> =
        etl {
            let! (path: string) = perform Effect.Workspace

            if isNull path then
                invalidOp "The node has no workspace: the engine has no folder for it. Make the engine with Engine(workFolder = ...)."

            Directory.CreateDirectory path |> ignore
            return path
        }

    /// A parameter of the run, as a source. Give its value with `Engine.Set`.
    let param<'T> (name: string) : Node<'T> = source name () (perform (Effect.Param name))

    /// The value of `node`, as its change since the last build of the node that runs. It is a read of `node`,
    /// as `let! value = node` is.
    /// - `Same`: the content hash is the hash that the last build got. The engine loads no value.
    /// - `Delta`: the result of `differ` for the value of the last build and the value now. The sink of `node`
    ///   must keep that version: `Sink.fileWithPrevious`, `Etl.files`.
    /// - `Whole`: the value now, in each other case.
    /// `differ` gets the old value and the new value: `Diff.set`, `Diff.byKey`, `Diff.files`, or `Diff.none`
    /// for a value that is new as a whole.
    let changes (differ: 'T -> 'T -> 'D) (node: Node<'T>) : Etl<Change<'T, 'D>> =
        perform (
            Effect.Changes(
                node,
                box (Same: Change<'T, 'D>),
                (fun current -> box (Whole(unbox<'T> current): Change<'T, 'D>)),
                (fun old current -> box (Delta(differ (unbox<'T> old) (unbox<'T> current)): Change<'T, 'D>))
            )
        )

    /// The last output of the node that runs, or nothing when its sink has no complete output: for code that
    /// makes the new output from the last one and the changes of its inputs. Ask for it before the code changes
    /// the output.
    let previous<'T> : Etl<'T option> = perform (Effect.Previous(fun value -> box (Some(unbox<'T> value))))

    /// A node that writes its file itself, for example with DuckDB. `write` gets the file to write, and the value
    /// of the node is that file. Write the file with `Blob.WriteFile` or `Blob.Write`, after the last read of a
    /// node.
    let file (name: string) (args: 'A) (store: IStore) (ext: string) (write: Blob -> Etl<unit>) : Node<Blob> =
        let sink =
            { Stamp = fun slot -> Stamp.read store (slot.Path ext)
              Save =
                fun slot trace (out: Blob) ->
                    task {
                        // An old file can be there: only the hash says that this run wrote the file.
                        match out.Content with
                        | None ->
                            return invalidOp $"The code of the node '{slot.Name}' did not write its file {out.Uri}."
                        | Some content ->
                            do! Stamp.write store out.Key { Trace = trace; Content = content }
                            return out, content
                    }
              Load = fun slot -> Task.FromResult(Blob(store, slot.Path ext))
              Previous = Sink.noPrevious }

        node name args sink (etl {
            let! (slot: Slot, touch: unit -> unit) = perform Effect.Place
            let key = slot.Path ext

            // The first write tells the engine, and makes the old stamp not valid: see `Stamp.clear`.
            let out =
                Blob(
                    store,
                    key,
                    fun () ->
                        touch ()
                        Stamp.clear store key :> Task
                )

            do! write out
            return out
        })

    /// A node whose output is a set of files, for example the files that a process writes. `write` gets a
    /// writer: the tools of the node write to its scratch folder or to its workspace, and the code then registers
    /// each file of the output. The value of the node is the set of the files.
    /// The content hash of the node is the hash of the manifest: the path, the length and the hash of each file.
    /// Thus the nodes after this node run again only when a file is new, different or gone.
    /// The sink keeps the manifest before the current one: `Etl.changes Diff.files` gives the files that are
    /// new, different or gone.
    let files (name: string) (args: 'A) (store: IStore) (write: FileSetWriter -> Etl<unit>) : Node<FileSet> =
        let manifest (slot: Slot) = slot.Path "files.json"
        let previous (slot: Slot) = slot.Path "files.previous.json"

        let sink =
            { Stamp = fun slot -> Stamp.read store (manifest slot)
              Save =
                fun slot trace (set: FileSet) ->
                    task {
                        let! content = store.Write(manifest slot, (fun stream -> Manifest.write stream set.Files))
                        do! Stamp.write store (manifest slot) { Trace = trace; Content = content }
                        return set, content
                    }
              Load =
                fun slot ->
                    task {
                        let! files = Manifest.read store (manifest slot)
                        return FileSet(store, slot.Key, files)
                    }
              Previous =
                fun slot ->
                    task {
                        match! Stamp.read store (previous slot) with
                        | None -> return None
                        | Some stamp ->
                            let! files = Manifest.read store (previous slot)
                            return Some(FileSet(store, slot.Key, files), stamp.Content)
                    } }

        node name args sink (etl {
            let! (slot: Slot, touch: unit -> unit) = perform Effect.Place
            let! token = cancellationToken
            let! scratch = scratch
            let! (workspace: string) = perform Effect.Workspace
            // The last manifest says which files the store has only if its stamp is complete. After a build that
            // stopped, the store can have a file that is not the file of the manifest.
            let! stamp = Stamp.read store (manifest slot)
            let! last = (if stamp.IsSome then Manifest.read store (manifest slot) else Task.FromResult [||])
            let known = last |> Array.map (fun file -> KeyValuePair(file.Path, file)) |> Dictionary

            // Before the code changes a file: the engine knows it, the last manifest stays as the version before
            // this one, and the stamp is not valid (see `Stamp.clear`).
            let before () : Task =
                task {
                    touch ()
                    do! Stamp.keep store (manifest slot) (previous slot)
                    do! Stamp.clear store (manifest slot)
                }

            let out = FileSetWriter(store, slot.Key, known, scratch, workspace, token, before)
            do! write out
            do! out.Begin()
            return FileSet(store, slot.Key, out.Entries)
        })

/// The data of a file that changes when the file changes.
type FileStamp =
    { Path: string
      Length: int64
      Modified: DateTime }

/// The content of a file, as a hash.
type FileContent = { Path: string; Content: Hash }

/// The data of a folder that changes when a file in it is new, changed or gone.
type FolderStamp =
    {
        Path: string
        /// The number of the files.
        Files: int
        /// The sum of the sizes of the files.
        Length: int64
        /// The time of the newest change of a file, in UTC. It is `DateTime.MinValue` for a folder with no file.
        Modified: DateTime
    }

/// Sources for the files of this computer. A source for S3 or for a table is `Etl.source` with different code.
module Source =
    /// A file, identified by its size and the time of its last change. The engine does not read the file.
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

    /// A source whose value is different in each run. A node with it in its arguments runs in each run. The
    /// content hash of that node then controls the nodes after it: with the same output, they do not run.
    let eachRun: Node<Guid> = Etl.source "each-run" () (etl { return Guid.NewGuid() })

    /// A source whose value changes one time in each period: the start of the period, in UTC. A node with it
    /// in its arguments runs one time in each period.
    let every (period: TimeSpan) : Node<DateTime> =
        Etl.source "every" period (etl {
            return DateTime(DateTime.UtcNow.Ticks / period.Ticks * period.Ticks, DateTimeKind.Utc)
        })

    /// A file, identified by its content. The engine reads the file in each run.
    let fileContent (path: string) : Node<FileContent> =
        let path = Path.GetFullPath path

        Etl.source "file-content" path (etl {
            use stream = File.OpenRead path
            return ({ Path = path; Content = Hash.ofStream stream }: FileContent)
        })

/// The sources that have an optional argument.
// A function of a module cannot have an optional argument. F# finds `Source.folder` in this type, and
// `Source.file` in the module `Source`.
[<AbstractClass; Sealed>]
type Source =
    /// A folder, identified by the number of its files, the sum of their sizes and the time of the newest change.
    /// The engine reads the list of the files, and not their content. `pattern` selects files by their name, for
    /// example `*.csv`. The files in the folders of the folder are included.
    static member folder(path: string, ?pattern: string) : Node<FolderStamp> =
        let path = Path.GetFullPath path
        let pattern = defaultArg pattern "*"

        Etl.source "folder" (path, pattern) (etl {
            let info = DirectoryInfo path

            if not info.Exists then
                raise (DirectoryNotFoundException $"The folder of a source does not exist: {path}")

            let files = info.GetFiles(pattern, SearchOption.AllDirectories)

            return
                { Path = path
                  Files = files.Length
                  Length = files |> Array.sumBy (fun file -> file.Length)
                  Modified =
                    if files.Length = 0 then
                        DateTime.MinValue
                    else
                        files |> Array.map (fun file -> file.LastWriteTimeUtc) |> Array.max }
        })
