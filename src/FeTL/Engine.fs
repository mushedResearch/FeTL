namespace FeTL

open System
open System.Collections.Concurrent
open System.Collections.Generic
open System.Diagnostics
open System.Globalization
open System.IO
open System.Runtime.CompilerServices
open System.Runtime.ExceptionServices
open System.Text
open System.Text.Json
open System.Threading
open System.Threading.Tasks
open Microsoft.FSharp.Reflection

/// What a run does for a node.
type Action =
    /// Runs the code of a source, to get the hash of its value.
    | Probe
    /// The output is current: the code does not run to its end.
    | Reuse
    /// Runs the code and keeps the result in the sink.
    | Build
    /// Runs the code of a node that has no sink.
    | Compute
    /// Only in a plan: the output exists, and a node that it read builds. The node builds only if the content
    /// of that node changes.
    | Unknown

/// What the code of a node did in a run or in a plan.
type Ran =
    /// The code did not start.
    | NotStarted
    /// The code started, and the engine stopped it at a read: the output is current, or a plan cannot continue.
    | Stopped
    /// The code ran to its end.
    | ToEnd

/// A node in a plan or in a run.
type Step =
    { Node: Node
      Action: Action
      /// The hash of the content of the output. In a plan, a node that builds has no content yet.
      Content: Hash option
      /// The time of the code of the node, of the tasks that the code waits for, and of the sink. It is 0 in a plan.
      Seconds: float
      /// The time that the node waited: for a thread, for a free place, for a limit, or for the value of another node.
      Waited: float
      /// The nodes that the code read outside its arguments, in the sequence of the reads. Empty when the code did not run.
      Reads: Node list
      /// What the code of the node did.
      Ran: Ran
      /// Why the node builds, or why a plan does not know its action. Empty for other actions.
      Why: string }

/// The failure of the code or of the sink of a node. `InnerException` is the cause.
type NodeFailedException(node: Node, cause: exn) =
    inherit Exception($"The node '{node}' failed: {cause.Message}", cause)
    member _.Node = node

/// What an event of a run says about a node.
type EventKind =
    /// The engine starts the code of the node.
    | Started
    /// The node ended with no failure: the step says what the run did for it, and how long.
    | Ended of Step
    /// The code or the sink of the node failed, or a cancellation stopped the node. A node that reads a node
    /// that failed has this event too, with the failure of that node.
    | Failed of exn

/// One event of a run: see `Engine.Events`. `string event` is a line for a log.
type RunEvent =
    { /// The time of the event, in UTC.
      Time: DateTime
      Node: Node
      Kind: EventKind }

    /// The event as text, with no time.
    member event.Text: string =
        let seconds (value: float) = value.ToString("F3", CultureInfo.InvariantCulture)

        match event.Kind with
        | Started -> $"start {event.Node}"
        | Failed cause ->
            match cause with
            | :? OperationCanceledException -> $"cancel {event.Node}"
            | :? NodeFailedException as failure when failure.Node.Id = event.Node.Id ->
                $"fail {event.Node}: {failure.InnerException.Message}"
            | _ -> $"fail {event.Node}: {cause.Message}"
        | Ended step ->
            let action = (string step.Action).ToLowerInvariant()

            let code =
                match step.Ran with
                | NotStarted -> "the code did not start"
                | Stopped -> $"the engine stopped the code after {seconds step.Seconds} s"
                | ToEnd -> $"ran {seconds step.Seconds} s"

            let waited = if step.Waited >= 0.001 then $", waited {seconds step.Waited} s" else ""
            let why = if step.Why = "" then "" else $", because {step.Why}"
            $"{action} {event.Node}: {code}{waited}{why}"

    override event.ToString() =
        event.Time.ToString("HH:mm:ss.fff", CultureInfo.InvariantCulture) + " " + event.Text

/// The result of the evaluation of a node in a run.
type internal Outcome =
    { /// The hash of the content. None only in a plan for a node that builds or is unknown.
      Content: Hash option
      /// The value: the sink loads it at the first use.
      Value: Lazy<Task<obj>>
      /// Captured dispatch info so parallel consumers never race on a shared exception stack trace.
      Failure: ExceptionDispatchInfo }

/// The state of a plan: `Engine.Plan`.
[<Sealed; AllowNullLiteral>]
type internal PlanRun() =
    member val Cells = ConcurrentDictionary<Hash, Cell>()
    member val Steps = ResizeArray<Step>()
    member val Shown = HashSet<Hash>()

/// The evaluation of one node in a run or in a plan.
and [<Sealed; AllowNullLiteral>] internal Cell(node: Node, plan: PlanRun, trackEntries: bool) =
    let mutable claimed = 0

    [<VolatileField>]
    let mutable touched = false

    let entries = if trackEntries then ResizeArray<struct (string * Hash * Hash * obj)>() else null

    member _.Node = node
    member _.Plan = plan
    member _.Dry = not (isNull plan)
    member _.Claim() : bool = Interlocked.CompareExchange(&claimed, 1, 0) = 0

    member val Done = TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously)
    member val Stamp: Stamp option = None with get, set
    member val Recorded: Read[] = Array.empty with get, set
    member val Replaying = false with get, set
    member val Reads = ResizeArray<Read>()
    member val Seen = HashSet<Hash>()
    member val ArgsKnown = true with get, set
    member val Extra = ResizeArray<Node>()
    member val CutOff = false with get, set
    member val Verdict = Reuse with get, set
    member val Started = false with get, set
    member val Why = "" with get, set

    member _.Touched
        with get () = touched
        and set (value: bool) = touched <- value

    member val Busy = 0L with get, set
    member val Waited = 0L with get, set
    member val Mark = 0L with get, set
    member val Held = false with get, set
    member val Scratch: string = null with get, set

    member _.Entries = entries

    member _.AddEntry(name: string, key: Hash, content: Hash, value: obj) =
        if not (isNull entries) then
            entries.Add(struct (name, key, content, value))

    member cell.Lap(busy: bool) =
        let now = Stopwatch.GetTimestamp()

        if busy then
            cell.Busy <- cell.Busy + (now - cell.Mark)
        else
            cell.Waited <- cell.Waited + (now - cell.Mark)

        cell.Mark <- now

module internal Run =
    let ready (value: obj) : Lazy<Task<obj>> = Lazy<Task<obj>>(Task.FromResult value)

    let failed (failure: exn) : Outcome =
        { Content = None
          Value = null
          Failure = ExceptionDispatchInfo.Capture failure }

    let notKnown: Outcome =
        { Content = None
          Value = null
          Failure = null }

    let failureHash (failure: exn) : Hash =
        let inner =
            match failure with
            | :? NodeFailedException as nf when not (isNull nf.InnerException) -> nf.InnerException
            | _ -> failure

        Hash.ofText $"fetl-failed|{inner.GetType().FullName}|{inner.Message}"

    let effectTypeName (t: Type) : string =
        if FSharpType.IsUnion(t, true) && not (isNull t.DeclaringType) && FSharpType.IsUnion(t.DeclaringType, true) then
            t.DeclaringType.Name
        else
            t.Name

/// One run of a pipeline. An engine reads each source one time and keeps each value that it got: make a new
/// engine to read the sources again.
[<Sealed>]
type Engine(?maxParallel: int, ?log: IStore, ?cancellationToken: CancellationToken, ?workFolder: string) =
    let gate = new SemaphoreSlim(defaultArg maxParallel Environment.ProcessorCount)
    let token = defaultArg cancellationToken CancellationToken.None
    let workFolder = workFolder |> Option.map Path.GetFullPath
    let trackEntries = log.IsSome

    let scratchOf (node: Node) : string =
        let root =
            match workFolder with
            | Some folder -> Path.Combine(folder, "scratch")
            | None -> Path.GetTempPath()

        let name = node.Name.Replace('/', '-')
        let folder = Path.Combine(root, $"fetl-{name}-{node.Id.Short}-{Guid.NewGuid():N}")
        Directory.CreateDirectory folder |> ignore
        folder

    let workspaceOf (node: Node) : string =
        match workFolder with
        | Some folder -> Path.Combine(folder, "work", node.Slot.Key)
        | None -> null

    let parameters = ConcurrentDictionary<string, obj>()
    let handlers = ConcurrentDictionary<Type, struct ((obj -> Task<obj>) * bool)>()
    let steps = ConcurrentQueue<Step>()
    let events = ConcurrentQueue<RunEvent>()
    let eventLock = obj ()
    let mutable listeners: (RunEvent -> unit) list = []
    let forced = ConcurrentDictionary<Hash, unit>()
    let cells = ConcurrentDictionary<Hash, Cell>()

    // Active dependency edges (parent -> child -> refcount) guarded by `edges` lock for O(V+E) cycle detection.
    let edges = Dictionary<Cell, Dictionary<Cell, int>>(HashIdentity.Reference)

    let failureOf (node: Node) (cause: exn) : exn =
        match cause with
        | :? NodeFailedException -> cause
        | :? OperationCanceledException when token.IsCancellationRequested -> cause
        | _ -> NodeFailedException(node, cause)

    let handlerOf (effect: obj) : struct ((obj -> Task<obj>) * bool) voption =
        let actualType = effect.GetType()
        let mutable effectType = actualType
        let mutable handler = Unchecked.defaultof<struct ((obj -> Task<obj>) * bool)>
        let mutable found = false

        while not found && not (isNull effectType) do
            if handlers.TryGetValue(effectType, &handler) then
                found <- true
            else
                effectType <- effectType.BaseType

        if not found then
            let ifaces = actualType.GetInterfaces()
            let mutable i = 0

            while not found && i < ifaces.Length do
                if handlers.TryGetValue(ifaces[i], &handler) then
                    found <- true
                else
                    i <- i + 1

        if found then ValueSome handler else ValueNone

    let emit (cell: Cell) (kind: EventKind) =
        if not cell.Dry then
            lock eventLock (fun () ->
                let event =
                    { Time = DateTime.UtcNow
                      Node = cell.Node
                      Kind = kind }

                events.Enqueue event

                for listener in listeners do
                    try
                        listener event
                    with _ ->
                        ())

    let record (cell: Cell) (action: Action) (content: Hash option) =
        let step =
            { Node = cell.Node
              Action = action
              Content = content
              Seconds = (if cell.Dry then 0.0 else float cell.Busy / float Stopwatch.Frequency)
              Waited = (if cell.Dry then 0.0 else float cell.Waited / float Stopwatch.Frequency)
              Reads = List.ofSeq cell.Extra
              Ran =
                (if not cell.Started then NotStarted
                 elif cell.CutOff then Stopped
                 else ToEnd)
              Why =
                (match action with
                 | Build
                 | Unknown -> cell.Why
                 | _ -> "") }

        if cell.Dry then
            cell.Plan.Steps.Add step
        else
            steps.Enqueue step
            emit cell (Ended step)

    let failed (cell: Cell) (failure: exn) : Outcome =
        emit cell (Failed failure)
        Run.failed failure

    let loaderOf (node: Node) : Lazy<Task<obj>> =
        lazy
            (task {
                try
                    return! node.Ops.Load node.Slot token
                with cause ->
                    return raise (failureOf node cause)
            })

    let addEdgeLocked (from: Cell) (onto: Cell) =
        let targets =
            match edges.TryGetValue from with
            | true, map -> map
            | false, _ ->
                let map = Dictionary<Cell, int>(HashIdentity.Reference)
                edges[from] <- map
                map

        match targets.TryGetValue onto with
        | true, count -> targets[onto] <- count + 1
        | false, _ -> targets[onto] <- 1

    let removeEdge (from: Cell) (onto: Cell) =
        if not (isNull from) then
            lock edges (fun () ->
                match edges.TryGetValue from with
                | true, targets ->
                    match targets.TryGetValue onto with
                    | true, count when count > 1 -> targets[onto] <- count - 1
                    | true, _ ->
                        targets.Remove onto |> ignore

                        if targets.Count = 0 then
                            edges.Remove from |> ignore
                    | false, _ -> ()
                | false, _ -> ())

    let addClaimEdge (from: Cell) (onto: Cell) =
        if not (isNull from) then
            lock edges (fun () -> addEdgeLocked from onto)

    /// Checks whether adding `waiter -> target` would form a cycle; if not, records the edge.
    let tryAddWaitEdge (waiter: Cell) (target: Cell) : exn option =
        if isNull waiter then
            None
        else
            lock edges (fun () ->
                if obj.ReferenceEquals(waiter, target) then
                    Some(
                        InvalidOperationException
                            $"The node '{waiter.Node}' needs the node '{target.Node}', and '{target.Node}' needs '{waiter.Node}'. The run would not end."
                        :> exn
                    )
                else
                    // BFS from `target` to `waiter` for shortest cycle path.
                    let prev = Dictionary<Cell, Cell>(HashIdentity.Reference)
                    let queue = Queue<Cell>()
                    prev[target] <- null
                    queue.Enqueue target
                    let mutable found = false

                    while not found && queue.Count > 0 do
                        let current = queue.Dequeue()

                        match edges.TryGetValue current with
                        | true, neighbors ->
                            for next in neighbors.Keys do
                                if obj.ReferenceEquals(next, waiter) then
                                    prev[waiter] <- current
                                    found <- true
                                elif not (prev.ContainsKey next) then
                                    prev[next] <- current
                                    queue.Enqueue next
                        | false, _ -> ()

                    if found then
                        let names = List<string>()
                        let mutable cursor = waiter

                        while not (isNull cursor) do
                            names.Add $"'{cursor.Node}'"
                            cursor <- prev[cursor]

                        names.Reverse()
                        let path = if names.Count > 2 then " through " + String.concat ", " names else ""

                        Some(
                            InvalidOperationException
                                $"The node '{waiter.Node}' needs the node '{target.Node}', and '{target.Node}' needs '{waiter.Node}'{path}. The run would not end."
                            :> exn
                        )
                    else
                        addEdgeLocked waiter target
                        None)

    let stop (cell: Cell) (verdict: Action) : 'T =
        cell.CutOff <- true
        cell.Verdict <- verdict
        raise (CutoffException())

    let touch (cell: Cell) : unit =
        if cell.CutOff then
            raise (CutoffException())
        elif cell.Dry then
            cell.Why <- "the code changes the output before its last read"
            stop cell Build
        else
            cell.Touched <- true

    let note (cell: Cell) (key: Hash) (content: Hash option) (node: Node voption) (subject: string) (dedup: bool) : unit =
        let shouldRecord = if dedup then cell.Seen.Add key else true

        if shouldRecord then
            match node with
            | ValueSome dep -> cell.Extra.Add dep
            | ValueNone -> ()

            match content with
            | None ->
                cell.Why <- $"{subject} is not known before a run"
                stop cell Unknown
            | Some content ->
                let index = cell.Reads.Count
                cell.Reads.Add { Key = key; Content = content }

                if cell.Replaying then
                    let recorded = cell.Recorded

                    if index < recorded.Length && recorded[index].Key = key && recorded[index].Content = content then
                        if index = recorded.Length - 1 then
                            if cell.Touched then
                                cell.Replaying <- false
                                cell.Why <- "the code changed the output before its last read"
                            else
                                stop cell Reuse
                    else
                        cell.Replaying <- false

                        cell.Why <-
                            if index < recorded.Length && recorded[index].Key = key then
                                $"{subject} is different"
                            else
                                "the reads of the code are different from the reads of the last build"

                        if cell.Dry then
                            stop cell Build

    let argsOf (cell: Cell) (args: Outcome[]) : ExceptionDispatchInfo =
        let node = cell.Node
        let mutable failure: ExceptionDispatchInfo = null

        for i in 0 .. args.Length - 1 do
            let dep = node.Deps[i]
            let outcome = args[i]
            cell.Seen.Add dep.Id |> ignore

            if not (isNull outcome.Failure) then
                let ex = outcome.Failure.SourceException

                if isNull failure && (node.IsStored || ex :? OperationCanceledException) then
                    failure <- outcome.Failure

                cell.Reads.Add { Key = dep.Id; Content = Run.failureHash ex }
            else
                match outcome.Content with
                | Some content ->
                    cell.Reads.Add { Key = dep.Id; Content = content }

                    if trackEntries then
                        let value = if dep.IsSource then outcome.Value.Value.Result else null
                        cell.AddEntry(dep.Name, dep.Id, content, value)
                | None ->
                    if cell.ArgsKnown then
                        cell.Why <- $"the content of '{dep}' is not known before a run"

                    cell.ArgsKnown <- false

        failure

    let writeLog (cell: Cell) (trace: FeTL.Trace) (content: Hash) : Task =
        match log with
        | None -> Task.CompletedTask
        | Some store ->
            let node = cell.Node

            store.Write(
                "_fetl/" + node.Slot.Path "json",
                (fun stream _ ->
                    use writer = new Utf8JsonWriter(stream, JsonWriterOptions(Indented = true))
                    writer.WriteStartObject()
                    writer.WriteString("name", node.Name)
                    writer.WriteString("id", node.Id.Value)
                    writer.WriteString("args", node.Args)
                    writer.WriteString("inputs", trace.Inputs.Value)
                    writer.WriteString("content", content.Value)
                    writer.WriteString("built", DateTime.UtcNow.ToString "O")
                    writer.WriteString("why", cell.Why)
                    writer.WriteNumber("seconds", float cell.Busy / float Stopwatch.Frequency)
                    writer.WriteNumber("waited", float cell.Waited / float Stopwatch.Frequency)
                    writer.WriteStartArray "deps"

                    if not (isNull cell.Entries) then
                        for struct (name, key, read, value) in cell.Entries do
                            writer.WriteStartObject()
                            writer.WriteString("name", name)
                            writer.WriteString("id", key.Value)
                            writer.WriteString("content", read.Value)

                            if not (isNull value) then
                                let text = Hash.canonical value
                                writer.WriteString("value", (if text.Length > 500 then text.Substring(0, 500) else text))

                            writer.WriteEndObject()

                    writer.WriteEndArray()
                    writer.WriteEndObject()
                    writer.Flush()
                    Task.CompletedTask),
                token
            )
            :> Task

    let removeScratch (cell: Cell) =
        if not (isNull cell.Scratch) then
            try
                Directory.Delete(cell.Scratch, true)
            with _ ->
                ()

            cell.Scratch <- null

    let releaseLimit (cell: Cell) =
        match cell.Node.Limit with
        | Some limit when cell.Held ->
            cell.Held <- false
            limit.Gate.Release() |> ignore
        | _ -> ()

    let holdLimit (cell: Cell) (ct: CancellationToken) : Task =
        match cell.Node.Limit with
        | Some limit ->
            if not ct.IsCancellationRequested && limit.Gate.Wait 0 then
                cell.Held <- true
                Task.CompletedTask
            else
                task {
                    do! limit.Gate.WaitAsync ct
                    cell.Held <- true
                }
        | None -> Task.CompletedTask

    let rec show (plan: PlanRun) (node: Node) : unit =
        if plan.Shown.Add node.Id then
            Array.iter (show plan) node.Deps

            match cells.TryGetValue node.Id with
            | true, cell when cell.Done.Task.IsCompletedSuccessfully && isNull cell.Done.Task.Result.Failure ->
                plan.Steps.Add
                    { Node = node
                      Action = Probe
                      Content = cell.Done.Task.Result.Content
                      Seconds = 0.0
                      Waited = 0.0
                      Reads = []
                      Ran = ToEnd
                      Why = "" }
            | _ -> ()

    let checkRead (cell: Cell) (dep: Node) : unit =
        if cell.Node.IsSource && not dep.IsSource then
            invalidOp $"The source '{cell.Node}' reads the node '{dep}', which is not a source."

    let noteNode (cell: Cell) (dep: Node) (outcome: Outcome) : unit =
        if not (cell.Seen.Contains dep.Id) then
            if trackEntries then
                match outcome.Content with
                | Some content ->
                    let value = if dep.IsSource then outcome.Value.Value.Result else null
                    cell.AddEntry(dep.Name, dep.Id, content, value)
                | None -> ()

            note cell dep.Id outcome.Content (ValueSome dep) $"the content of '{dep}'" true

    let noteFailure (cell: Cell) (dep: Node) (ex: exn) : unit =
        if not (cell.Seen.Contains dep.Id) then
            let h = Run.failureHash ex

            if trackEntries then
                cell.AddEntry(dep.Name, dep.Id, h, null)

            note cell dep.Id (Some h) (ValueSome dep) $"the content of '{dep}'" true

    let rec read (cell: Cell) (dep: Node) : Task<Outcome> =
        task {
            checkRead cell dep
            let! outcome = outputOf cell cell.Plan (Stopwatch.GetTimestamp()) dep

            if not (isNull outcome.Failure) then
                let ex = outcome.Failure.SourceException

                if not (ex :? OperationCanceledException && token.IsCancellationRequested) then
                    noteFailure cell dep ex

                outcome.Failure.Throw()

            noteNode cell dep outcome
            return outcome
        }

    and all (parent: Cell) (plan: PlanRun) (deps: Node[]) : Task<Outcome[]> =
        task {
            if deps.Length = 0 then
                return Array.empty
            elif deps.Length = 1 || not (isNull plan) then
                let outcomes = Array.zeroCreate<Outcome> deps.Length

                for i in 0 .. deps.Length - 1 do
                    let! outcome = outputOf parent plan (Stopwatch.GetTimestamp()) deps[i]
                    outcomes[i] <- outcome

                return outcomes
            else
                let asked = Stopwatch.GetTimestamp()
                let tasks = deps |> Array.map (fun dep -> Task.Run<Outcome>(fun () -> outputOf parent plan asked dep))
                return! Task.WhenAll tasks
        }

    and outputOf (parent: Cell) (plan: PlanRun) (asked: int64) (node: Node) : Task<Outcome> =
        task {
            // Keep deep node chains and recursion off the CLR stack on both descent and ascent.
            if not (RuntimeHelpers.TryEnsureSufficientExecutionStack()) then
                do! Task.Yield()

            let dry = not (isNull plan) && not node.IsSource
            let table = if dry then plan.Cells else cells
            let cell = table.GetOrAdd(node.Id, (fun _ -> Cell(node, (if dry then plan else null), trackEntries)))

            let! outcome =
                if cell.Claim() then
                    task {
                        addClaimEdge parent cell

                        try
                            cell.Waited <- Stopwatch.GetTimestamp() - asked
                            let! result = evaluate cell
                            cell.Done.SetResult result
                            return result
                        finally
                            removeEdge parent cell
                    }
                elif cell.Done.Task.IsCompleted then
                    cell.Done.Task
                else
                    match tryAddWaitEdge parent cell with
                    | Some cycleFailure -> Task.FromResult(Run.failed cycleFailure)
                    | None ->
                        task {
                            try
                                return! cell.Done.Task
                            finally
                                removeEdge parent cell
                        }

            if not (isNull plan) && node.IsSource then
                show plan node

            if not (RuntimeHelpers.TryEnsureSufficientExecutionStack()) then
                do! Task.Yield()

            return outcome
        }

    and evaluate (cell: Cell) : Task<Outcome> =
        task {
            let node = cell.Node

            try
                try
                    token.ThrowIfCancellationRequested()
                    let! args = all cell cell.Plan node.Deps
                    let failure = argsOf cell args

                    if not (isNull failure) then
                        return failed cell failure.SourceException
                    elif node.IsSource then
                        let! value = runBody cell
                        let content = Hash.ofValue value
                        record cell Probe (Some content)

                        return
                            { Content = Some content
                              Value = Run.ready value
                              Failure = null }
                    elif not node.IsStored then
                        return! compute cell
                    else
                        return! stored cell
                with cause ->
                    if cell.CutOff then
                        return ended cell
                    else
                        return failed cell (failureOf node cause)
            finally
                releaseLimit cell
        }

    and ended (cell: Cell) : Outcome =
        let node = cell.Node

        if not node.IsStored then
            record cell Compute None
            Run.notKnown
        else
            match cell.Verdict with
            | Reuse ->
                let content = cell.Stamp.Value.Content
                record cell Reuse (Some content)

                { Content = Some content
                  Value = loaderOf node
                  Failure = null }
            | verdict ->
                record cell verdict None
                Run.notKnown

    and compute (cell: Cell) : Task<Outcome> =
        task {
            let node = cell.Node

            if not cell.ArgsKnown then
                record cell Compute None
                return Run.notKnown
            else
                let! value = runBody cell

                if cell.CutOff then
                    return ended cell
                else
                    let content =
                        Hash.combine (seq {
                            node.Id

                            for read in cell.Reads do
                                read.Content
                        })

                    record cell Compute (Some content)

                    return
                        { Content = Some content
                          Value = Run.ready value
                          Failure = null }
        }

    and stored (cell: Cell) : Task<Outcome> =
        task {
            let node = cell.Node
            let args = node.Deps.Length

            let! stamp =
                if forced.ContainsKey node.Id then
                    Task.FromResult None
                else
                    node.Ops.Stamp node.Slot token

            let inputs = Hash.combine (cell.Reads |> Seq.truncate args |> Seq.map (fun read -> read.Content))

            let whyNow () : string =
                match stamp with
                | None when forced.ContainsKey node.Id -> "the node is forced"
                | None -> "the sink has no complete output"
                | Some stamp ->
                    let old = stamp.Trace.Reads

                    let different =
                        seq { 0 .. args - 1 }
                        |> Seq.tryFind (fun i -> i >= old.Length || old[i] <> cell.Reads[i])

                    match different with
                    | Some i when i < old.Length && old[i].Key = cell.Reads[i].Key ->
                        $"the content of '{node.Deps[i]}' is different"
                    | _ -> "the content of a node in the arguments is different"

            match stamp with
            | Some _ when not cell.ArgsKnown ->
                record cell Unknown None
                return Run.notKnown
            | Some stamp when stamp.Trace.Inputs = inputs ->
                cell.Stamp <- Some stamp

                if stamp.Trace.Reads.Length <= args then
                    record cell Reuse (Some stamp.Content)

                    return
                        { Content = Some stamp.Content
                          Value = loaderOf node
                          Failure = null }
                else
                    cell.Recorded <- stamp.Trace.Reads
                    cell.Replaying <- true
                    let! value = runBody cell

                    if cell.CutOff then
                        return ended cell
                    else
                        if cell.Why = "" then
                            cell.Why <- "the code ended before the last read of the last build"

                        if cell.Dry then
                            record cell Build None
                            return Run.notKnown
                        else
                            return! save cell inputs value
            | _ when cell.Dry ->
                cell.Why <- whyNow ()
                record cell Build None
                return Run.notKnown
            | _ ->
                cell.Stamp <- stamp
                cell.Why <- whyNow ()
                let! value = runBody cell

                if cell.CutOff then
                    return ended cell
                else
                    return! save cell inputs value
        }

    and save (cell: Cell) (inputs: Hash) (value: obj) : Task<Outcome> =
        task {
            let node = cell.Node
            let trace: FeTL.Trace = { Inputs = inputs; Reads = cell.Reads.ToArray() }
            let! saved, content = node.Ops.Save node.Slot trace value token
            cell.Lap true
            do! writeLog cell trace content
            record cell Build (Some content)

            return
                { Content = Some content
                  Value = Run.ready saved
                  Failure = null }
        }

    and runBody (cell: Cell) : Task<obj> =
        task {
            let node = cell.Node
            token.ThrowIfCancellationRequested()
            cell.Mark <- Stopwatch.GetTimestamp()
            do! holdLimit cell token

            let mutable hasGate = false

            let acquireGate (ct: CancellationToken) : Task =
                if not ct.IsCancellationRequested && gate.Wait 0 then
                    hasGate <- true
                    cell.Lap false
                    Task.CompletedTask
                else
                    task {
                        do! gate.WaitAsync ct
                        hasGate <- true
                        cell.Lap false
                    }

            let releaseGate () =
                if hasGate then
                    hasGate <- false
                    cell.Lap true
                    gate.Release() |> ignore

            let checkActive () =
                if cell.CutOff then
                    raise (CutoffException())

                token.ThrowIfCancellationRequested()

            let awaitBusy (allowInDry: bool) (work: Task<'T>) : Task<'T> =
                checkActive ()

                if not allowInDry && cell.Dry then
                    cell.Why <- "the code runs an external operation that a plan does not execute"
                    stop cell Unknown

                if work.IsCompleted then
                    work
                else
                    task {
                        releaseGate ()
                        let mutable result = Unchecked.defaultof<'T>
                        let mutable failure: ExceptionDispatchInfo = null

                        try
                            try
                                let! v = work.WaitAsync token
                                result <- v
                            with cause ->
                                failure <- ExceptionDispatchInfo.Capture cause
                        finally
                            cell.Lap true

                        do! acquireGate CancellationToken.None

                        if not (isNull failure) then
                            failure.Throw()

                        return result
                    }

            let awaitBusyUnit (work: Task) : Task<unit> =
                checkActive ()

                if cell.Dry then
                    cell.Why <- "the code runs an external operation that a plan does not execute"
                    stop cell Unknown

                if work.IsCompletedSuccessfully then
                    Task.FromResult()
                elif work.IsCompleted then
                    task { do! work }
                else
                    task {
                        releaseGate ()
                        let mutable failure: ExceptionDispatchInfo = null

                        try
                            try
                                do! work.WaitAsync token
                            with cause ->
                                failure <- ExceptionDispatchInfo.Capture cause
                        finally
                            cell.Lap true

                        do! acquireGate CancellationToken.None

                        if not (isNull failure) then
                            failure.Throw()
                    }

            let awaitNode (work: unit -> Task<'T>) : Task<'T> =
                checkActive ()

                task {
                    releaseGate ()
                    releaseLimit cell
                    let mutable result = Unchecked.defaultof<'T>
                    let mutable failure: ExceptionDispatchInfo = null

                    try
                        let! v = work ()
                        result <- v
                    with cause ->
                        failure <- ExceptionDispatchInfo.Capture cause

                    if not cell.CutOff then
                        do! holdLimit cell CancellationToken.None
                        do! acquireGate CancellationToken.None

                    if not (isNull failure) then
                        failure.Throw()

                    return result
                }

            let ctx =
                { new IRunContext with
                    member _.Token = token
                    member _.Slot = node.Slot
                    member _.CheckActive() = checkActive ()
                    member _.Touch() = touch cell

                    member _.Scratch() =
                        checkActive ()

                        if cell.Dry then
                            cell.Why <- "the code asks for a scratch folder, which a plan does not create"
                            stop cell Unknown

                        if isNull cell.Scratch then
                            cell.Scratch <- scratchOf node

                        cell.Scratch

                    member _.Workspace() =
                        checkActive ()

                        if cell.Dry then
                            cell.Why <- "the code asks for a workspace folder, which a plan does not create"
                            stop cell Unknown

                        workspaceOf node

                    member _.Param<'T>(name: string) =
                        checkActive ()

                        if not node.IsSource || node.Name <> name then
                            invalidOp $"The node '{node}' cannot read the parameter '{name}'. Read the node of the parameter."

                        match parameters.TryGetValue name with
                        | true, value -> unbox<'T> value
                        | _ -> invalidOp $"The parameter '{name}' has no value. Give it a value with Engine.Set before the run."

                    member _.ReadNode<'T>(depObj: obj) =
                        let dep = depObj :?> Node

                        awaitNode (fun () ->
                            task {
                                let! outcome = read cell dep
                                let! value = outcome.Value.Value
                                return unbox<'T> value
                            })

                    member _.ReadNodes<'T>(depObjs: obj[]) =
                        let deps = Array.map (fun (d: obj) -> d :?> Node) depObjs

                        awaitNode (fun () ->
                            task {
                                Array.iter (checkRead cell) deps
                                let! outcomes = all cell cell.Plan deps

                                let mutable firstFailure: ExceptionDispatchInfo = null

                                for i in 0 .. outcomes.Length - 1 do
                                    let outcome = outcomes[i]

                                    if not (isNull outcome.Failure) then
                                        let ex = outcome.Failure.SourceException

                                        if ex :? OperationCanceledException && token.IsCancellationRequested then
                                            outcome.Failure.Throw()

                                        if isNull firstFailure then
                                            firstFailure <- outcome.Failure

                                if not (isNull firstFailure) then
                                    for i in 0 .. deps.Length - 1 do
                                        let outcome = outcomes[i]

                                        if not (isNull outcome.Failure) then
                                            noteFailure cell deps[i] outcome.Failure.SourceException
                                        else
                                            noteNode cell deps[i] outcome

                                    firstFailure.Throw()

                                for i in 0 .. deps.Length - 1 do
                                    noteNode cell deps[i] outcomes[i]

                                let! values = Task.WhenAll(outcomes |> Array.map (fun outcome -> outcome.Value.Value))
                                return Array.map unbox<'T> values
                            })

                    member _.Changes<'T, 'D>(depObj: obj, differ: 'T -> 'T -> 'D) =
                        let dep = depObj :?> Node

                        awaitNode (fun () ->
                            task {
                                let! outcome = read cell dep
                                let current = outcome.Content.Value

                                let old =
                                    match cell.Stamp with
                                    | Some stamp -> stamp.Trace.Reads |> Array.tryFind (fun r -> r.Key = dep.Id)
                                    | None -> None

                                match old with
                                | Some old when old.Content = current -> return Same
                                | Some old ->
                                    let! previous = dep.Ops.Previous dep.Slot token

                                    match previous with
                                    | Some(value, content) when content = old.Content ->
                                        let! now = outcome.Value.Value
                                        return Delta(differ (unbox<'T> value) (unbox<'T> now))
                                    | _ ->
                                        let! now = outcome.Value.Value
                                        return Whole(unbox<'T> now)
                                | None ->
                                    let! now = outcome.Value.Value
                                    return Whole(unbox<'T> now)
                            })

                    member _.Previous<'T>() =
                        checkActive ()

                        if cell.Touched then
                            invalidOp $"The node '{node}' asked for its last output after it started to change the output."

                        match cell.Stamp with
                        | None -> Task.FromResult None
                        | Some _ ->
                            task {
                                let! value = awaitBusy true (node.Ops.Load node.Slot token)
                                return Some(unbox<'T> value)
                            }

                    member _.Perform<'E, 'R when 'E :> IEffect<'R>>(effect: 'E) =
                        checkActive ()

                        match handlerOf (box effect) with
                        | ValueNone -> raise (UnhandledEffect(effect.GetType().Name))
                        | ValueSome(struct (handler, false)) ->
                            if cell.Dry then
                                cell.Why <- $"the code performs the effect '{effect.GetType().Name}', which a plan does not execute"
                                stop cell Unknown

                            task {
                                let! value = awaitBusy false (handler (box effect))
                                return unbox<'R> value
                            }
                        | ValueSome(struct (handler, true)) ->
                            task {
                                let! value = awaitBusy true (handler (box effect))
                                let name = Run.effectTypeName (effect.GetType())
                                let key = Hash.ofText $"fetl-effect|{name}|{Hash.canonical effect}"
                                let content = Hash.ofValue value

                                if trackEntries then
                                    cell.AddEntry(name, key, content, value)

                                note cell key (Some content) ValueNone $"the answer to the effect '{name}'" false
                                return unbox<'R> value
                            }

                    member _.Await<'T>(work: Task<'T>) = awaitBusy false work

                    member _.AwaitValueTask<'T>(work: ValueTask<'T>) =
                        checkActive ()

                        if cell.Dry then
                            cell.Why <- "the code runs an external operation that a plan does not execute"
                            stop cell Unknown

                        if work.IsCompletedSuccessfully then
                            Task.FromResult work.Result
                        else
                            awaitBusy false (work.AsTask())

                    member _.AwaitValueTaskUnit(work: ValueTask) =
                        checkActive ()

                        if cell.Dry then
                            cell.Why <- "the code runs an external operation that a plan does not execute"
                            stop cell Unknown

                        if work.IsCompletedSuccessfully then
                            Task.FromResult()
                        else
                            awaitBusyUnit (work.AsTask())

                    member _.AwaitAsync<'T>(work: Async<'T>) =
                        checkActive ()

                        if cell.Dry then
                            cell.Why <- "the code runs an external operation that a plan does not execute"
                            stop cell Unknown

                        awaitBusy false (Async.StartAsTask(work, cancellationToken = token)) }

            do! acquireGate token
            cell.Started <- true
            emit cell Started

            try
                return! node.Ops.Run ctx
            finally
                releaseGate ()
                removeScratch cell
        }

    let rootOf (plan: PlanRun) (node: Node) (load: bool) : Task<obj> =
        Task.Run<obj>(fun () ->
            task {
                let! outcome = outputOf null plan (Stopwatch.GetTimestamp()) node

                if not (isNull outcome.Failure) then
                    outcome.Failure.Throw()

                if load then
                    return! outcome.Value.Value
                else
                    return null
            })

    /// Gives the value of a parameter. Do this before the run reads the parameter.
    member _.Set(parameter: Node<'T>, value: 'T) : unit =
        if cells.ContainsKey parameter.Id then
            invalidOp $"The run read the parameter '{parameter.Name}' already. Make a new engine for a different value."

        parameters[parameter.Name] <- box value

    /// Plug point: the answer to a typed effect `'E :> IEffect<'R>`, performed with `Etl.perform`.
    /// The engine does not track what the handler reads; use `HandleRead` for data dependencies.
    member _.Handle<'E, 'R when 'E :> IEffect<'R>>(handler: 'E -> Task<'R>) : unit =
        let answer (effect: obj) : Task<obj> =
            task {
                let! value = handler (unbox<'E> effect)
                return box value
            }

        handlers[typeof<'E>] <- struct (answer, false)

    /// Plug point: the answer to a typed effect `'E :> IEffect<'R>` recorded as a traced read of the node.
    /// Both the effect and its answer must be hashable by `Hash.ofValue`. Invoked in plans as well as runs.
    member _.HandleRead<'E, 'R when 'E :> IEffect<'R>>(handler: 'E -> Task<'R>) : unit =
        let answer (effect: obj) : Task<obj> =
            task {
                let! value = handler (unbox<'E> effect)
                return box value
            }

        handlers[typeof<'E>] <- struct (answer, true)

    /// Builds a node in this run even when its stamp is current. Do this before the run reads the node.
    member _.Force(node: Node) : unit =
        if not node.IsStored then
            invalidArg "node" $"The node '{node}' has no sink. Only a node with a sink can be forced."

        if cells.ContainsKey node.Id then
            invalidOp $"The run read the node '{node}' already. Force it before the run reads it."

        forced[node.Id] <- ()

    /// Makes `node` and all its dependencies current and returns its value.
    member _.Run(node: Node<'T>) : Task<'T> =
        task {
            let! value = rootOf null node true
            return unbox<'T> value
        }

    /// Makes `node` current without loading its value.
    member _.Ensure(node: Node) : Task<unit> =
        task {
            let! _ = rootOf null node false
            return ()
        }

    /// Dry-runs `root` without building or writing: runs sources and replays traced reads.
    member _.Plan(root: Node) : Task<Step list> =
        let plan = PlanRun()

        task {
            let! _ = rootOf plan root false
            return List.ofSeq plan.Steps
        }

    /// The steps completed so far, in completion order.
    member _.Steps: Step list = List.ofSeq steps

    /// The events recorded so far, in order.
    member _.Events: RunEvent list = List.ofSeq events

    /// Attaches a listener invoked sequentially for each run event. Handler exceptions are ignored.
    member _.OnEvent(handler: RunEvent -> unit) : unit =
        lock eventLock (fun () -> listeners <- listeners @ [ handler ])

/// The graph of a pipeline: the nodes, and the arguments that are nodes.
module Graph =
    let private sorted (roots: Node seq) (more: Node -> Node seq) : Node list =
        let seen = HashSet<Hash>()
        let sorted = ResizeArray<Node>()
        let pending = Stack<struct (Node * bool)>()

        for root in Seq.rev (List.ofSeq roots) do
            pending.Push(struct (root, false))

        while pending.Count > 0 do
            let struct (node, visited) = pending.Pop()

            if visited then
                sorted.Add node
            elif seen.Add node.Id then
                pending.Push(struct (node, true))

                for next in Seq.rev (Seq.append node.Deps (more node) |> List.ofSeq) do
                    if not (seen.Contains next.Id) then
                        pending.Push(struct (next, false))

        List.ofSeq sorted

    /// Each node that `roots` depend on through their arguments, in topological order.
    let nodes (roots: Node seq) : Node list = sorted roots (fun _ -> Seq.empty)

    /// The graph as a Mermaid flowchart, annotated with actions and dynamic reads from `steps`.
    let mermaid (roots: Node seq) (steps: Step seq) : string =
        let actions = Dictionary<Hash, Action>()
        let reads = Dictionary<Hash, Node list>()

        for step in steps do
            actions[step.Node.Id] <- step.Action

            if not step.Reads.IsEmpty then
                reads[step.Node.Id] <- step.Reads

        let readsOf (node: Node) : Node seq =
            match reads.TryGetValue node.Id with
            | true, read -> Seq.ofList read
            | _ -> Seq.empty

        let all = sorted roots readsOf
        let index = all |> List.mapi (fun i node -> node.Id, i) |> dict
        let text = StringBuilder("flowchart LR\n")

        for node in all do
            let lines =
                [ node.Name
                  if node.Label <> "" then
                      node.Label
                  match actions.TryGetValue node.Id with
                  | true, action -> $"({action})".ToLowerInvariant()
                  | _ -> () ]

            let shape =
                if node.IsSource then ("([", "])")
                elif node.IsStored then ("[", "]")
                else ("(", ")")

            let joined = String.concat "<br/>" lines
            text.Append($"    n{index[node.Id]}{fst shape}\"{joined}\"{snd shape}\n") |> ignore

        for node in all do
            for dep in node.Deps do
                text.Append($"    n{index[dep.Id]} --> n{index[node.Id]}\n") |> ignore

            for read in readsOf node do
                text.Append($"    n{index[read.Id]} -.-> n{index[node.Id]}\n") |> ignore

        text.ToString()
