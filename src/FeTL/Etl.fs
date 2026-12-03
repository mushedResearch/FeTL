namespace FeTL

open System
open System.Collections.Generic
open System.Runtime.CompilerServices
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Tasks
open Microsoft.FSharp.Core.CompilerServices

/// Raised when code performs an effect that has no handler registered on the engine.
exception UnhandledEffect of string

/// Marker interface for a plug-in effect whose handler returns `'R`.
type IEffect<'R> =
    interface end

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
        let safe = if name.Length > 0 && Char.IsAsciiDigit name[0] then "_" + name else name
        $"{safe}_{slot.Id.Short}"

/// The change of the value of a node since the last build of the node that reads it: see `Etl.changes`.
type Change<'T, 'D> =
    /// The value is the same as in the last build.
    | Same
    /// The difference between the value of the last build and the value now.
    | Delta of 'D
    /// All of the value now. No difference is known: the node that reads has no complete output, or the sink
    /// of the value does not have the version of the last build.
    | Whole of 'T

/// Internal signal raised to unwind a traced node whose recorded reads all matched.
/// Inherits `Exception` (not `OperationCanceledException`) so user cancellation handlers do not catch cache hits.
[<Sealed>]
type internal CutoffException() =
    inherit Exception("The engine stopped the code of a node: the output of the node is current.")

/// Execution context supplied by `Engine` to the body of a running node.
type internal IRunContext =
    abstract Token: CancellationToken
    abstract Slot: Slot
    abstract CheckActive: unit -> unit
    abstract Touch: unit -> unit
    abstract Scratch: unit -> string
    abstract Workspace: unit -> string
    abstract Param<'T> : name: string -> 'T
    abstract ReadNode<'T> : node: obj -> Task<'T>
    abstract ReadNodes<'T> : nodes: obj[] -> Task<'T[]>
    abstract Changes<'T, 'D> : node: obj * differ: ('T -> 'T -> 'D) -> Task<Change<'T, 'D>>
    abstract Previous<'T> : unit -> Task<'T option>
    abstract Perform<'E, 'R when 'E :> IEffect<'R>> : effect: 'E -> Task<'R>
    abstract Await<'T> : work: Task<'T> -> Task<'T>
    abstract AwaitValueTask<'T> : work: ValueTask<'T> -> Task<'T>
    abstract AwaitValueTaskUnit: work: ValueTask -> Task<unit>
    abstract AwaitAsync<'T> : work: Async<'T> -> Task<'T>

/// The code of a node, as a value: the result of `etl { ... }`.
[<Struct>]
type Etl<'T> =
    internal
    | Etl of run: (IRunContext -> Task<'T>)

    member internal code.Run(ctx: IRunContext) : Task<'T> = let (Etl run) = code in run ctx

/// Converts any C#/F# awaitable (`Task`, `YieldAwaitable`, etc.) into a `Task<'T>` with a sync fast path.
module Awaitable =
    let inline toTask< ^Awaitable, 'T, ^Awaiter
        when ^Awaitable: (member GetAwaiter: unit -> ^Awaiter)
        and ^Awaiter :> ICriticalNotifyCompletion
        and ^Awaiter: (member get_IsCompleted: unit -> bool)
        and ^Awaiter: (member GetResult: unit -> 'T)>
        (source: ^Awaitable)
        : Task<'T> =
        let awaiter = (^Awaitable: (member GetAwaiter: unit -> ^Awaiter) source)

        if (^Awaiter: (member get_IsCompleted: unit -> bool) awaiter) then
            try
                Task.FromResult(^Awaiter: (member GetResult: unit -> 'T) awaiter)
            with cause ->
                Task.FromException<'T> cause
        else
            let completion = TaskCompletionSource<'T>(TaskCreationOptions.RunContinuationsAsynchronously)

            (awaiter :> ICriticalNotifyCompletion)
                .UnsafeOnCompleted(
                    Action(fun () ->
                        try
                            completion.SetResult(^Awaiter: (member GetResult: unit -> 'T) awaiter)
                        with cause ->
                            completion.SetException cause)
                )

            completion.Task

/// The builder of `etl { ... }`.
type EtlBuilder() =
    member _.Return(x: 'T) : Etl<'T> = Etl(fun _ -> Task.FromResult x)
    member _.ReturnFrom(code: Etl<'T>) : Etl<'T> = code
    member _.ReturnFrom(work: Task<'T>) : Etl<'T> = Etl(fun ctx -> ctx.Await work)
    member _.ReturnFrom(work: ValueTask<'T>) : Etl<'T> = Etl(fun ctx -> ctx.AwaitValueTask work)
    member _.ReturnFrom(work: ValueTask) : Etl<unit> = Etl(fun ctx -> ctx.AwaitValueTaskUnit work)
    member _.ReturnFrom(work: Async<'T>) : Etl<'T> = Etl(fun ctx -> ctx.AwaitAsync work)
    member _.Zero() : Etl<unit> = Etl(fun _ -> Task.FromResult())
    member _.Delay(f: unit -> Etl<'T>) : Etl<'T> = Etl(fun ctx -> (f ()).Run ctx)

    member _.Combine(a: Etl<unit>, b: Etl<'T>) : Etl<'T> =
        Etl(fun ctx ->
            let t = a.Run ctx

            if t.IsCompletedSuccessfully && RuntimeHelpers.TryEnsureSufficientExecutionStack() then
                b.Run ctx
            else
                task {
                    do! t

                    if not (RuntimeHelpers.TryEnsureSufficientExecutionStack()) then
                        do! Task.Yield()

                    return! b.Run ctx
                })

    member _.Bind(code: Etl<'T>, cont: 'T -> Etl<'R>) : Etl<'R> =
        Etl(fun ctx ->
            let t = code.Run ctx

            if t.IsCompletedSuccessfully && RuntimeHelpers.TryEnsureSufficientExecutionStack() then
                (cont t.Result).Run ctx
            else
                task {
                    let! value = t

                    if not (RuntimeHelpers.TryEnsureSufficientExecutionStack()) then
                        do! Task.Yield()

                    return! (cont value).Run ctx
                })

    member b.Bind(work: Task<'T>, cont: 'T -> Etl<'R>) : Etl<'R> =
        b.Bind(Etl(fun ctx -> ctx.Await work), cont)

    member b.Bind(work: ValueTask<'T>, cont: 'T -> Etl<'R>) : Etl<'R> =
        b.Bind(Etl(fun ctx -> ctx.AwaitValueTask work), cont)

    member b.Bind(work: ValueTask, cont: unit -> Etl<'R>) : Etl<'R> =
        b.Bind(Etl(fun ctx -> ctx.AwaitValueTaskUnit work), cont)

    member b.Bind(work: Async<'T>, cont: 'T -> Etl<'R>) : Etl<'R> =
        b.Bind(Etl(fun ctx -> ctx.AwaitAsync work), cont)

    member _.While(guard: unit -> bool, body: Etl<unit>) : Etl<unit> =
        Etl(fun ctx ->
            task {
                while guard () do
                    do! body.Run ctx
            })

    member _.For(items: seq<'T>, body: 'T -> Etl<unit>) : Etl<unit> =
        Etl(fun ctx ->
            task {
                for item in items do
                    do! (body item).Run ctx
            })

    member _.For(items: IAsyncEnumerable<'T>, body: 'T -> Etl<unit>) : Etl<unit> =
        Etl(fun ctx ->
            task {
                let enumerator = items.GetAsyncEnumerator ctx.Token
                let mutable failure: ExceptionDispatchInfo = null

                try
                    let mutable more = true

                    while more do
                        let! hasNext = ctx.AwaitValueTask(enumerator.MoveNextAsync())

                        if hasNext then
                            do! (body enumerator.Current).Run ctx
                        else
                            more <- false
                with cause ->
                    failure <- ExceptionDispatchInfo.Capture cause

                do! enumerator.DisposeAsync()

                if not (isNull failure) then
                    failure.Throw()
            })

    member _.TryWith(body: Etl<'T>, catch: exn -> Etl<'T>) : Etl<'T> =
        Etl(fun ctx ->
            task {
                try
                    return! body.Run ctx
                with
                | :? CutoffException as cutoff ->
                    ExceptionDispatchInfo.Throw cutoff
                    return Unchecked.defaultof<'T>
                | cause -> return! (catch cause).Run ctx
            })

    member _.TryFinally(body: Etl<'T>, fin: unit -> unit) : Etl<'T> =
        Etl(fun ctx ->
            task {
                try
                    return! body.Run ctx
                finally
                    fin ()
            })

    member _.Using(resource: 'T when 'T :> IDisposable, body: 'T -> Etl<'R>) : Etl<'R> =
        Etl(fun ctx ->
            task {
                use r = resource
                return! (body r).Run ctx
            })

/// `let!` and `return!` for any other awaitable (`Task`, `YieldAwaitable`, etc.).
/// Kept in a separate module opened before `EtlBuilder` extensions so `Task<'T>` prefers the intrinsic overload.
[<AutoOpen>]
module EtlBuilderAwaitable =
    type EtlBuilder with
        [<NoEagerConstraintApplication>]
        member inline b.Bind< ^Awaitable, 'T, 'R, ^Awaiter
            when ^Awaitable: (member GetAwaiter: unit -> ^Awaiter)
            and ^Awaiter :> ICriticalNotifyCompletion
            and ^Awaiter: (member get_IsCompleted: unit -> bool)
            and ^Awaiter: (member GetResult: unit -> 'T)>
            (source: ^Awaitable, cont: 'T -> Etl<'R>)
            : Etl<'R> =
            b.Bind(Awaitable.toTask source, cont)

        [<NoEagerConstraintApplication>]
        member inline b.ReturnFrom< ^Awaitable, 'T, ^Awaiter
            when ^Awaitable: (member GetAwaiter: unit -> ^Awaiter)
            and ^Awaiter :> ICriticalNotifyCompletion
            and ^Awaiter: (member get_IsCompleted: unit -> bool)
            and ^Awaiter: (member GetResult: unit -> 'T)>
            (source: ^Awaitable)
            : Etl<'T> =
            b.ReturnFrom(Awaitable.toTask source)

[<AutoOpen>]
module EtlBuilderInstance =
    /// The code of a node: see `EtlBuilder`.
    let etl = EtlBuilder()
