namespace FeTL

open System
open System.Collections.Concurrent
open System.Collections.Generic
open System.Diagnostics
open System.Globalization
open System.IO
open System.Text
open System.Text.Json
open System.Threading
open System.Threading.Tasks
open EffectfulCode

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
    {
        Node: Node
        Action: Action
        /// The hash of the content of the output. In a plan, a node that builds has no content yet.
        Content: Hash option
        /// The time of the code of the node, of the tasks that the code waits for, and of the sink. It is 0 in a
        /// plan.
        Seconds: float
        /// The time that the node waited: for a thread, for a free place, for a limit, or for the value of a
        /// different node.
        Waited: float
        /// The nodes that the code read and that are not in the arguments, in the sequence of the reads. It is
        /// empty when the code did not run.
        Reads: Node list
        /// What the code of the node did.
        Ran: Ran
        /// Why the node builds, or why a plan does not know its action. It is empty for each other action.
        Why: string
    }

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

/// One event of a run: see `Engine.Events`. `string event` is a line for a log, for example
/// `17:38:09.650 build prices: ran 0.520 s, because the sink has no complete output`.
type RunEvent =
    {
        /// The time of the event, in UTC.
        Time: DateTime
        Node: Node
        Kind: EventKind
    }

    /// The event as text, with no time.
    member event.Text: string =
        let seconds (value: float) = value.ToString("F3", CultureInfo.InvariantCulture)

        match event.Kind with
        | Started -> $"start {event.Node}"
        | Failed cause ->
            match cause with
            | :? OperationCanceledException -> $"cancel {event.Node}"
            // The failure of this node: its message has the name of the node already.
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

/// The effects of the code of the engine. That code is `etl { }` code, as the code of a node is: the loop of a
/// strand runs the two.
type internal Op =
    /// Runs code as a callee. Its frame is linked to the frame that waits for it (`Frame.Caller`), thus the
    /// depth of the calls is on the heap, and not on the CLR stack.
    | Call of (IFrameContext -> Frame)
    /// Runs each code at the same time, each in a strand of its own. The answer is the results, as `obj[]`.
    | Fork of (IFrameContext -> Frame)[]

/// How the engine stops the code of a node whose output is current: the failure of the effect that the code
/// waits for. The `finally` and `use` of the code run, as for a cancellation.
type internal Cutoff() =
    inherit OperationCanceledException("The engine stopped the code of a node: the output of the node is current.")

/// The result of the evaluation of a node in a run. A failure is a value here: the code of the engine raises it
/// only in the code of the node that reads the node.
type internal Outcome =
    {
        /// The hash of the content. Nothing only in a plan, for a node that builds.
        Content: Hash option
        /// The value: the sink loads it at the first use.
        Value: Lazy<Task<obj>>
        Failure: exn
    }

/// One loop of frames: code, the code that it called, and so on. Each frame waits for the frame that it called.
/// One thread runs a strand at a time.
// The strand is the scheduler of its frames: they use its pools.
[<Sealed; AllowNullLiteral>]
type internal Strand() =
    inherit Scheduler()

    /// The frame to continue with, while the strand waits for a task.
    member val Current: Frame = null with get, set

    /// True while the strand has a place of `maxParallel` for the next step of the code of a node.
    member val HasPlace = false with get, set

    /// The result of the first frame.
    member val Done = TaskCompletionSource<obj>(TaskCreationOptions.RunContinuationsAsynchronously)

/// The state of a plan: `Engine.Plan`.
[<Sealed; AllowNullLiteral>]
type internal PlanRun() =
    member val Cells = ConcurrentDictionary<Hash, Cell>()
    member val Steps = ResizeArray<Step>()
    member val Shown = HashSet<Hash>()

/// The evaluation of one node in a run or in a plan. It is the context of the frame of the code of the node:
/// the loop finds there who made an effect.
// The strand that runs the code of the node changes the fields. `Touched` is the exception: the code of a task
// sets it.
and [<Sealed; AllowNullLiteral>] internal Cell(node: Node, plan: PlanRun) =
    let mutable claimed = 0

    [<VolatileField>]
    let mutable touched = false

    member _.Node = node

    /// The plan, or null in a run.
    member _.Plan = plan

    member _.Dry = not (isNull plan)

    /// True for the one caller that evaluates the node. Each other caller waits for `Done`.
    member _.Claim() : bool = Interlocked.CompareExchange(&claimed, 1, 0) = 0

    member val Done = TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously)

    /// The cell that evaluates this node as a part of its own evaluation, or null for the node of `Engine.Run`.
    member val Parent: Cell = null with get, set

    /// The strand that runs the code of the node.
    member val Strand: Strand = null with get, set

    /// The stamp of the output, when the sink has a complete output that the run can use.
    member val Stamp: Stamp option = None with get, set

    /// The reads of the stamp, while the code runs for the check of these reads.
    member val Recorded: Read[] = Array.empty with get, set

    /// True while each read of the code got the content of the stamp.
    member val Replaying = false with get, set

    /// The reads of this evaluation: the nodes in the arguments first.
    member val Reads = ResizeArray<Read>()

    /// The keys of `Reads`, and of each node in the arguments.
    member val Seen = HashSet<Hash>()

    /// False in a plan, when the content of a node in the arguments is not known.
    member val ArgsKnown = true with get, set

    /// For the log: the name, the key, the content and the value of a source, for each read.
    member val Entries = ResizeArray<struct (string * Hash * Hash * obj)>()

    /// The nodes that the code read and that are not in the arguments.
    member val Extra = ResizeArray<Node>()

    /// True when the engine stopped the code: `Verdict` says why.
    member val CutOff = false with get, set

    member val Verdict = Reuse with get, set

    /// True after the engine started the code.
    member val Started = false with get, set

    /// Why the node builds, or why a plan does not know its action.
    member val Why = "" with get, set

    /// True after the code started to change the output.
    member _.Touched
        with get () = touched
        and set (value: bool) = touched <- value

    member val Busy = 0L with get, set
    member val Waited = 0L with get, set
    member val Mark = 0L with get, set

    /// True while the node holds a place of its limit.
    member val Held = false with get, set

    /// The scratch folder, when the code asked for it.
    member val Scratch: string = null with get, set

    /// Adds the time since the last call to the time of the code, or to the time of the waits.
    member cell.Lap(busy: bool) =
        let now = Stopwatch.GetTimestamp()

        if busy then
            cell.Busy <- cell.Busy + (now - cell.Mark)
        else
            cell.Waited <- cell.Waited + (now - cell.Mark)

        cell.Mark <- now

    interface IFrameContext with
        member cell.Scheduler = cell.Strand :> Scheduler

/// The parts of the code of the engine.
module internal Run =
    /// `code` as a callee: a frame of its own.
    let call (code: Etl<'T>) : Etl<'T> =
        Etl.perform (Op.Call(fun context -> deferDynamic context code.Code))

    /// Each code at the same time.
    let fork (codes: Etl<'T>[]) : Etl<'T[]> =
        etl {
            let starts = codes |> Array.map (fun code -> fun (context: IFrameContext) -> deferDynamic context code.Code)
            let! (results: obj[]) = Etl.perform (Op.Fork starts)
            return Array.map unbox<'T> results
        }

    let ready (value: obj) : Lazy<Task<obj>> = Lazy<Task<obj>>(Task.FromResult value)

    let failed (failure: exn) : Outcome =
        { Content = None
          Value = null
          Failure = failure }

    /// The outcome of a node that builds, in a plan.
    let notKnown: Outcome =
        { Content = None
          Value = null
          Failure = null }

    /// The content of a node in the arguments that failed, for the hash of a node with no sink.
    let failedContent = Hash.ofText "fetl-failed"

/// One run of a pipeline. An engine reads each source one time and keeps each value that it got: make a new
/// engine to read the sources again.
/// `maxParallel` is the largest number of nodes whose code runs at the same time. Code that waits for a task or
/// for a different node is not in that number. A `Limit` is a second limit for some nodes.
/// `log`, when given, gets one JSON file for each output that the run builds: the name, the arguments and the
/// content hashes of what the code read.
/// `cancellationToken` stops the run. After its cancellation, the engine starts no code, and code that waits gets
/// OperationCanceledException at the place where it waits: its `finally` and `use` then run. The run ends with
/// that exception. A node that stopped has no stamp, and the next run builds it.
/// `workFolder` is the folder for the scratch folders and the workspaces of the nodes. Put it on the disk of the
/// store: a file of a scratch folder then goes to the store with a change of its name. With no such folder, a
/// scratch folder is in the temporary folder of the system, and a node cannot have a workspace.
[<Sealed>]
type Engine(?maxParallel: int, ?log: IStore, ?cancellationToken: CancellationToken, ?workFolder: string) =
    let gate = new SemaphoreSlim(defaultArg maxParallel Environment.ProcessorCount)
    let token = defaultArg cancellationToken CancellationToken.None
    let workFolder = workFolder |> Option.map Path.GetFullPath

    let scratchOf (node: Node) : string =
        let root =
            match workFolder with
            | Some folder -> Path.Combine(folder, "scratch")
            | None -> Path.GetTempPath()

        let name = node.Name.Replace('/', '-')
        let folder = Path.Combine(root, $"fetl-{name}-{node.Id.Short}-{Guid.NewGuid():N}")
        Directory.CreateDirectory folder |> ignore
        folder

    // The workspace of a node is constant: its name is made from the slot.
    let workspaceOf (node: Node) : string =
        match workFolder with
        | Some folder -> Path.Combine(folder, "work", node.Slot.Key)
        | None -> null

    let parameters = ConcurrentDictionary<string, obj>()
    // The handler of a type of effect, and true when the output is made from its answer.
    let handlers = ConcurrentDictionary<Type, struct ((obj -> Task<obj>) * bool)>()
    let steps = ConcurrentQueue<Step>()
    let events = ConcurrentQueue<RunEvent>()
    // The handlers of `OnEvent`. A lock on `events` guards the list, and gives the handlers one event at a time.
    let mutable listeners: (RunEvent -> unit) list = []
    let forced = ConcurrentDictionary<Hash, unit>()

    // One cell for each id: two equal nodes are one node for the run, and its code runs one time.
    let cells = ConcurrentDictionary<Hash, Cell>()

    // The waits of a cell for a node that a different caller evaluates: the cell that waits, and the cell of
    // that node. A lock on the list guards it.
    let waits = List<struct (Cell * Cell)>()

    // The failure of a node stays the failure of that node in each node that reads it. A cancellation is not
    // the failure of a node.
    let failureOf (node: Node) (cause: exn) : exn =
        match cause with
        | :? NodeFailedException -> cause
        | :? OperationCanceledException when token.IsCancellationRequested -> cause
        | _ -> NodeFailedException(node, cause)

    let handlerOf (effect: obj) : struct ((obj -> Task<obj>) * bool) voption =
        // A case of a union has a type of its own, below the type of the union.
        let mutable effectType = effect.GetType()
        let mutable handler = Unchecked.defaultof<struct ((obj -> Task<obj>) * bool)>

        while not (isNull effectType) && not (handlers.TryGetValue(effectType, &handler)) do
            effectType <- effectType.BaseType

        if isNull effectType then ValueNone else ValueSome handler

    /// An event of a run. A plan has no events of its own.
    // The lock makes the sequence of the handlers the sequence of `events`, with times that do not go back.
    let emit (cell: Cell) (kind: EventKind) =
        if not cell.Dry then
            lock events (fun () ->
                let event =
                    { Time = DateTime.UtcNow
                      Node = cell.Node
                      Kind = kind }

                events.Enqueue event

                for listener in listeners do
                    try
                        listener event
                    with _ ->
                        // A logger must not stop a run, and this code has no place to give the failure to.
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

    /// The outcome of a node that failed, with its event.
    let failed (cell: Cell) (failure: exn) : Outcome =
        emit cell (Failed failure)
        Run.failed failure

    /// The value of an output of the sink, at its first use.
    let loaderOf (node: Node) : Lazy<Task<obj>> =
        lazy
            (task {
                try
                    return! (node.Ops.Load node.Slot).WaitAsync token
                with cause ->
                    return raise (failureOf node cause)
            })

    /// True when `above` is `cell`, or evaluates `cell` as a part of its own evaluation.
    let isAbove (above: Cell) (cell: Cell) : bool =
        let mutable current = cell
        let mutable found = false

        while not found && not (isNull current) do
            if obj.ReferenceEquals(current, above) then
                found <- true
            else
                current <- current.Parent

        found

    /// Before `waiter` waits for `target`, a node that a different caller evaluates: the failure of a cycle, or
    /// nothing with the wait in `waits`. `target` cannot end when it is above `waiter`, or when a cell below it
    /// waits for a node that cannot end.
    let waitFor (waiter: Cell) (target: Cell) : exn option =
        if isNull waiter then
            None
        else
            lock waits (fun () ->
                let seen = HashSet<Cell>(HashIdentity.Reference)
                let pending = Stack<Cell>()
                pending.Push target
                let mutable cycle = false

                while not cycle && pending.Count > 0 do
                    let cell = pending.Pop()

                    if seen.Add cell then
                        if isAbove cell waiter then
                            cycle <- true
                        else
                            for struct (from, onto) in waits do
                                if isAbove cell from then
                                    pending.Push onto

                if cycle then
                    // When `target` is above `waiter`: the names from `target` down to `waiter`.
                    let names = List<string>()

                    if isAbove target waiter then
                        let mutable current = waiter

                        while not (obj.ReferenceEquals(current, target)) do
                            names.Add $"'{current.Node}'"
                            current <- current.Parent

                        names.Add $"'{target.Node}'"
                        names.Reverse()

                    let path = if names.Count > 2 then " through " + String.concat ", " names else ""

                    Some(
                        InvalidOperationException
                            $"The node '{waiter.Node}' needs the node '{target.Node}', and '{target.Node}' needs '{waiter.Node}'{path}. The run would not end."
                        :> exn
                    )
                else
                    waits.Add(struct (waiter, target))
                    None)

    let waited (waiter: Cell) (target: Cell) =
        lock waits (fun () -> waits.Remove(struct (waiter, target)) |> ignore)

    /// The engine stops the code of the cell: this is the failure of the effect that the code waits for.
    let stop (cell: Cell) (verdict: Action) : unit =
        cell.CutOff <- true
        cell.Verdict <- verdict
        raise (Cutoff())

    /// The code of the cell starts to change its output.
    let touch (cell: Cell) : unit =
        if cell.CutOff then
            // The code caught the stop, and now writes.
            raise (Cutoff())
        elif cell.Dry then
            // A plan writes nothing. Code that writes before its last read builds in each run.
            cell.Why <- "the code changes the output before its last read"
            stop cell Build
        else
            cell.Touched <- true

    /// One read of the code of a cell, with the content that it got: nothing in a plan, for a node that builds.
    /// `node` is the node that the code read, or nothing for an effect. `subject` names the content for a person.
    // The check of a stamp is here. While each read gets the content of the stamp, the code makes the reads of
    // the last build again. After the last read of the stamp, the output is current: the engine stops the code.
    let note (cell: Cell) (key: Hash) (content: Hash option) (node: Node voption) (subject: string) : unit =
        if cell.Seen.Add key then
            match node with
            | ValueSome node -> cell.Extra.Add node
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
                                // The code wrote before its last read: the output is not the output of the stamp.
                                cell.Replaying <- false
                                cell.Why <- "the code changed the output before its last read"
                            else
                                stop cell Reuse
                    else
                        // A different read, or a different content: from here, the code builds.
                        cell.Replaying <- false

                        cell.Why <-
                            if index < recorded.Length && recorded[index].Key = key then
                                $"{subject} is different"
                            else
                                "the reads of the code are different from the reads of the last build"

                        if cell.Dry then
                            stop cell Build

    /// The nodes in the arguments are the first reads of a node. The result is a failure that stops the node
    /// before its code, or null.
    let argsOf (cell: Cell) (args: Outcome[]) : exn =
        let node = cell.Node
        let mutable failure: exn = null

        for i in 0 .. args.Length - 1 do
            let dep = node.Deps[i]
            let outcome = args[i]
            cell.Seen.Add dep.Id |> ignore

            if not (isNull outcome.Failure) then
                // The code of a node with no sink can catch the failure where it reads the node. A node with a
                // sink has no trace for an output that is made with a failure.
                if isNull failure && (node.IsStored || outcome.Failure :? OperationCanceledException) then
                    failure <- outcome.Failure

                cell.Reads.Add { Key = dep.Id; Content = Run.failedContent }
            else
                match outcome.Content with
                | Some content ->
                    cell.Reads.Add { Key = dep.Id; Content = content }
                    let value = if dep.IsSource then outcome.Value.Value.Result else null
                    cell.Entries.Add(struct (dep.Name, dep.Id, content, value))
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
                fun stream ->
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

                    for struct (name, key, read, value) in cell.Entries do
                        writer.WriteStartObject()
                        writer.WriteString("name", name)
                        writer.WriteString("id", key.Value)
                        writer.WriteString("content", read.Value)

                        // The value of a source is small. It says why the content is different: the value of a
                        // parameter, the size and the time of a file.
                        if not (isNull value) then
                            let text = Hash.canonical value
                            writer.WriteString("value", (if text.Length > 500 then text.Substring(0, 500) else text))

                        writer.WriteEndObject()

                    writer.WriteEndArray()
                    writer.WriteEndObject()
                    writer.Flush()
                    Task.CompletedTask
            )
            :> Task

    let removeScratch (cell: Cell) =
        if not (isNull cell.Scratch) then
            try
                Directory.Delete(cell.Scratch, true)
            with _ ->
                // A file that a process holds stays. It has no effect on a result.
                ()

            cell.Scratch <- null

    // The node holds a place of its limit while its code and its sink run, but not while it waits for a
    // different node: two nodes with one limit then cannot stop each other.
    let release (cell: Cell) =
        match cell.Node.Limit with
        | Some limit when cell.Held ->
            cell.Held <- false
            limit.Gate.Release() |> ignore
        | _ -> ()

    let hold (cell: Cell) (token: CancellationToken) : Etl<unit> =
        etl {
            match cell.Node.Limit with
            | Some limit ->
                do! limit.Gate.WaitAsync token
                cell.Held <- true
            | None -> ()
        }

    /// The Probe steps of a source and of the sources in its arguments, for a plan.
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

    /// Gives the result of a task to the frame that waits for it.
    let deliver (frame: Frame) (source: Task<obj>) =
        try
            frame.Resume(source.GetAwaiter().GetResult())
        with cause ->
            frame.Fail cause

    /// Runs the frames of a strand until the strand ends, or waits for a task. A frame is the code of a node or
    /// the code of the engine. The loop continues with the callee of a frame, and gives the result of a frame
    /// that ended to its caller: the CLR stack does not grow with the depth of the calls.
    let rec drive (strand: Strand) : unit =
        try
            let mutable frame = strand.Current
            let mutable running = true

            while running do
                // The code of a node is the context of its frame. The other frames are the code of the engine.
                let cell =
                    match frame.Context with
                    | :? Cell as cell -> cell
                    | _ -> null

                if not (isNull cell) && not strand.HasPlace && not (gate.Wait 0) then
                    // This wait has no token: code that got a cancellation must make its next step, which runs
                    // its `finally` blocks.
                    strand.Current <- frame
                    running <- false

                    gate
                        .WaitAsync()
                        .ContinueWith(
                            (fun (_: Task) ->
                                strand.HasPlace <- true
                                drive strand),
                            CancellationToken.None,
                            TaskContinuationOptions.None,
                            TaskScheduler.Default
                        )
                    |> ignore
                else
                    let mutable failure: exn = null

                    if isNull cell then
                        try
                            frame.MoveNext()
                        with cause ->
                            failure <- cause
                    else
                        cell.Lap false

                        try
                            try
                                frame.MoveNext()
                            with cause ->
                                failure <- cause
                        finally
                            strand.HasPlace <- false
                            gate.Release() |> ignore
                            cell.Lap true

                    if not (isNull failure) then
                        // The failure of code is the failure of the effect that its caller waits for.
                        let caller = frame.Caller

                        if isNull caller then
                            running <- false
                            strand.Done.SetException failure
                        else
                            caller.Fail failure
                            frame <- caller
                    elif frame.IsDone then
                        let result = frame.Value
                        let caller = frame.Caller
                        frame.Release strand

                        if isNull caller then
                            running <- false
                            strand.Done.SetResult result
                        else
                            caller.Resume result
                            frame <- caller
                    else
                        match frame.Value with
                        | :? Op as op ->
                            match op with
                            | Op.Call start ->
                                let mutable callee: Frame = null

                                try
                                    callee <- start strand
                                with cause ->
                                    frame.Fail cause

                                if not (isNull callee) then
                                    callee.Caller <- frame
                                    frame <- callee
                            | Op.Fork starts ->
                                let children =
                                    starts
                                    |> Array.map (fun start ->
                                        let child = Strand()
                                        child.Current <- start child
                                        child)

                                for child in children do
                                    ThreadPool.UnsafeQueueUserWorkItem((fun (child: Strand) -> drive child), child, false)
                                    |> ignore

                                let all =
                                    task {
                                        let! results = Task.WhenAll(children |> Array.map (fun child -> child.Done.Task))
                                        return box results
                                    }

                                if park strand frame all then
                                    running <- false
                        | effect when not (isNull cell) ->
                            // The code of the engine answers the effect of the code of a node, as its callee.
                            let callee = deferDynamic strand (answer cell effect).Code
                            callee.Caller <- frame
                            frame <- callee
                        | :? Effect as effect ->
                            match effect with
                            | Effect.Await source ->
                                if park strand frame source then
                                    running <- false
                            | _ -> frame.Fail(UnhandledEffect(effect.GetType().Name))
                        | null -> frame.Fail(UnhandledEffect "null")
                        | effect -> frame.Fail(UnhandledEffect(effect.GetType().Name))
        with cause ->
            // A fault of the engine: the run must end.
            strand.Done.TrySetException cause |> ignore

    /// The strand waits for a task with `frame`: true. A task that ended gives its result at once: false.
    and park (strand: Strand) (frame: Frame) (source: Task<obj>) : bool =
        if source.IsCompleted then
            deliver frame source
            false
        else
            strand.Current <- frame

            // Not on the thread that ends the task: that thread can be in the loop of a different strand.
            source.ContinueWith(
                (fun (ended: Task<obj>) ->
                    deliver frame ended
                    drive strand),
                CancellationToken.None,
                TaskContinuationOptions.None,
                TaskScheduler.Default
            )
            |> ignore

            true

    /// The answer to an effect of the code of a node, as code. A failure of that code is raised in the code of
    /// the node, at the place of the effect.
    and answer (cell: Cell) (effect: obj) : Etl<obj> =
        let node = cell.Node

        if cell.CutOff then
            // The code caught the stop of the engine: each effect after it stops the code again.
            etl { return raise (Cutoff()) }
        else
            match effect with
            | :? Effect as effect ->
                match effect with
                | Effect.Need dep ->
                    waiting
                        cell
                        (etl {
                            let! outcome = read cell dep
                            return! outcome.Value.Value
                        })
                | Effect.NeedAll(deps, pack) ->
                    waiting
                        cell
                        (etl {
                            Array.iter (checkRead cell) deps
                            let! outcomes = all cell cell.Plan deps

                            for outcome in outcomes do
                                if not (isNull outcome.Failure) then
                                    raise outcome.Failure

                            for i in 0 .. deps.Length - 1 do
                                noteNode cell deps[i] outcomes[i]

                            let! values = Task.WhenAll(outcomes |> Array.map (fun outcome -> outcome.Value.Value))
                            return pack values
                        })
                | Effect.Changes(dep, same, whole, delta) ->
                    waiting
                        cell
                        (etl {
                            let! outcome = read cell dep
                            let current = outcome.Content.Value

                            let old =
                                match cell.Stamp with
                                | Some stamp -> stamp.Trace.Reads |> Array.tryFind (fun read -> read.Key = dep.Id)
                                | None -> None

                            match old with
                            | Some old when old.Content = current -> return same
                            | Some old ->
                                let! previous = (dep.Ops.Previous dep.Slot).WaitAsync token

                                match previous with
                                | Some(value, content) when content = old.Content ->
                                    let! now = outcome.Value.Value
                                    return delta value now
                                | _ ->
                                    let! now = outcome.Value.Value
                                    return whole now
                            | None ->
                                let! now = outcome.Value.Value
                                return whole now
                        })
                | Effect.Previous some ->
                    etl {
                        if cell.Touched then
                            invalidOp $"The node '{node}' asked for its last output after it started to change the output."

                        match cell.Stamp with
                        | None ->
                            cell.Lap true
                            return null
                        | Some _ ->
                            let! value = (node.Ops.Load node.Slot).WaitAsync token
                            cell.Lap true
                            return some value
                    }
                | Effect.Await source -> work cell (fun () -> source)
                | Effect.Start start -> work cell (fun () -> start token)
                | Effect.Slot ->
                    etl {
                        // The code writes its output itself, and the engine does not see the write.
                        touch cell
                        cell.Lap true
                        return box node.Slot
                    }
                | Effect.Place ->
                    etl {
                        cell.Lap true
                        return box (node.Slot, (fun () -> touch cell))
                    }
                | Effect.Scratch ->
                    etl {
                        if isNull cell.Scratch then
                            cell.Scratch <- scratchOf node

                        cell.Lap true
                        return box cell.Scratch
                    }
                | Effect.Workspace ->
                    etl {
                        cell.Lap true
                        return box (workspaceOf node)
                    }
                | Effect.Param name ->
                    etl {
                        // A parameter is a source, thus its value is a read of each node that gets it. A
                        // different node that reads the parameter directly would not run again for a new value.
                        if not node.IsSource || node.Name <> name then
                            invalidOp $"The node '{node}' cannot read the parameter '{name}'. Read the node of the parameter."

                        cell.Lap true

                        match parameters.TryGetValue name with
                        | true, value -> return value
                        | _ -> return invalidOp $"The parameter '{name}' has no value. Give it a value with Engine.Set before the run."
                    }
            | null -> etl { return raise (UnhandledEffect "null") }
            | _ ->
                match handlerOf effect with
                | ValueSome(struct (handler, false)) -> work cell (fun () -> handler effect)
                | ValueSome(struct (handler, true)) ->
                    etl {
                        // The answer is a read: the output is made from it.
                        let! value = (handler effect).WaitAsync token
                        let name = effect.GetType().Name
                        let key = Hash.ofText $"fetl-effect|{effect.GetType().FullName}|{Hash.canonical effect}"
                        let content = Hash.ofValue value

                        if not (cell.Seen.Contains key) then
                            cell.Entries.Add(struct (name, key, content, value))

                        cell.Lap true
                        note cell key (Some content) ValueNone $"the answer to the effect '{name}'"
                        return value
                    }
                | ValueNone -> etl { return raise (UnhandledEffect(effect.GetType().Name)) }

    /// A task that the code of a node waits for: its time is the time of the code.
    and work (cell: Cell) (start: unit -> Task<obj>) : Etl<obj> =
        etl {
            try
                let! value = (start ()).WaitAsync token
                return value
            finally
                cell.Lap true
        }

    /// `code` waits for a different node: the node of the cell gives the place of its limit back for that time.
    and waiting (cell: Cell) (code: Etl<obj>) : Etl<obj> =
        etl {
            release cell
            let failure = ref (null: exn)
            let result = ref (null: obj)

            try
                let! value = code
                result.Value <- value
            with cause ->
                failure.Value <- cause

            // No token, as for a place of `maxParallel`. Code that the engine stopped needs no place.
            if not cell.CutOff then
                do! hold cell CancellationToken.None

            cell.Lap false

            if not (isNull failure.Value) then
                raise failure.Value

            return result.Value
        }

    and checkRead (cell: Cell) (dep: Node) : unit =
        // The content hash of a source must not need the code of a stored node: a plan runs the sources.
        if cell.Node.IsSource && not dep.IsSource then
            invalidOp $"The source '{cell.Node}' reads the node '{dep}', which is not a source."

    and noteNode (cell: Cell) (dep: Node) (outcome: Outcome) : unit =
        if not (cell.Seen.Contains dep.Id) then
            match outcome.Content with
            | Some content ->
                let value = if dep.IsSource then outcome.Value.Value.Result else null
                cell.Entries.Add(struct (dep.Name, dep.Id, content, value))
            | None -> ()

            note cell dep.Id outcome.Content (ValueSome dep) $"the content of '{dep}'"

    /// One read of a node by the code of a cell: the node is made current, and the read goes to the trace. A
    /// failure of the node is raised here.
    and read (cell: Cell) (dep: Node) : Etl<Outcome> =
        etl {
            checkRead cell dep
            let! outcome = Run.call (outputOf cell cell.Plan (Stopwatch.GetTimestamp()) dep)

            if not (isNull outcome.Failure) then
                raise outcome.Failure

            noteNode cell dep outcome
            return outcome
        }

    /// The outcomes of nodes, which are evaluated at the same time. A plan evaluates them one after the other:
    /// its steps then have a constant sequence.
    and all (parent: Cell) (plan: PlanRun) (deps: Node[]) : Etl<Outcome[]> =
        etl {
            if deps.Length = 0 then
                return Array.empty
            elif deps.Length = 1 || not (isNull plan) then
                let outcomes = Array.zeroCreate<Outcome> deps.Length

                for i in 0 .. deps.Length - 1 do
                    let! outcome = Run.call (outputOf parent plan (Stopwatch.GetTimestamp()) deps[i])
                    outcomes[i] <- outcome

                return outcomes
            else
                // Each node is asked for now. Its strand starts when the pool has a thread for it.
                let asked = Stopwatch.GetTimestamp()
                return! Run.fork (deps |> Array.map (outputOf parent plan asked))
        }

    /// Makes a node current, and gives its outcome. `parent` is the cell that needs the node, and `asked` is the
    /// time when it asked for the node. The first caller evaluates the node, and each other caller waits for it.
    and outputOf (parent: Cell) (plan: PlanRun) (asked: int64) (node: Node) : Etl<Outcome> =
        etl {
            // A source is the same in a plan and in a run: its code runs one time.
            let dry = not (isNull plan) && not node.IsSource
            let table = if dry then plan.Cells else cells
            let cell = table.GetOrAdd(node.Id, (fun _ -> Cell(node, (if dry then plan else null))))

            if cell.Claim() then
                cell.Parent <- parent
                // The time from the request to this start is a wait: the strand of a node that runs at the same
                // time as other nodes waits for a thread of the pool. With few threads, a node waits there, and
                // not for a place of `maxParallel`.
                cell.Waited <- Stopwatch.GetTimestamp() - asked
                let! outcome = evaluate cell
                cell.Done.SetResult outcome

                if not (isNull plan) && node.IsSource then
                    show plan node

                return outcome
            elif cell.Done.Task.IsCompleted then
                if not (isNull plan) && node.IsSource then
                    show plan node

                return cell.Done.Task.Result
            else
                match waitFor parent cell with
                | Some failure -> return Run.failed failure
                | None ->
                    let! outcome = cell.Done.Task
                    waited parent cell

                    if not (isNull plan) && node.IsSource then
                        show plan node

                    return outcome
        }

    /// The evaluation of a node. A failure is in the outcome: this code raises nothing.
    and evaluate (cell: Cell) : Etl<Outcome> =
        etl {
            let node = cell.Node

            try
                try
                    token.ThrowIfCancellationRequested()
                    // The nodes in the arguments, at the same time: they are the first reads of the node.
                    let! args = all cell cell.Plan node.Deps
                    let failure = argsOf cell args

                    if not (isNull failure) then
                        return failed cell failure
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
                release cell
        }

    /// The outcome of a cell whose code the engine stopped.
    and ended (cell: Cell) : Outcome =
        let node = cell.Node

        if not node.IsStored then
            // In a plan: the code read a node whose content is not known.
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

    /// A node with no sink: its code runs one time in the run, and its value stays in the memory of the run.
    // The content hash is made from what the code read.
    and compute (cell: Cell) : Etl<Outcome> =
        etl {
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

    /// A node with a sink: the code runs to its end only when a read of the stamp gets a different content.
    and stored (cell: Cell) : Etl<Outcome> =
        etl {
            let node = cell.Node
            let args = node.Deps.Length

            let! stamp =
                if forced.ContainsKey node.Id then
                    Task.FromResult None
                else
                    (node.Ops.Stamp node.Slot).WaitAsync token

            let inputs = Hash.combine (cell.Reads |> Seq.truncate args |> Seq.map (fun read -> read.Content))

            // Why the node builds with no check of the reads of its code.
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
                    // A stamp of version 0.1.0 has no reads.
                    | _ -> "the content of a node in the arguments is different"

            match stamp with
            | Some _ when not cell.ArgsKnown ->
                // In a plan: a node in the arguments builds.
                record cell Unknown None
                return Run.notKnown
            | Some stamp when stamp.Trace.Inputs = inputs ->
                cell.Stamp <- Some stamp

                if stamp.Trace.Reads.Length <= args then
                    // The last build read only the nodes in the arguments: the code does not start.
                    record cell Reuse (Some stamp.Content)

                    return
                        { Content = Some stamp.Content
                          Value = loaderOf node
                          Failure = null }
                else
                    // The last build read more: the code makes these reads again, and `note` compares them.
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
                            return! save cell value
            | _ when cell.Dry ->
                cell.Why <- whyNow ()
                record cell Build None
                return Run.notKnown
            | _ ->
                // The stamp says what the last build read: `Etl.changes` and `Etl.previous` use it.
                cell.Stamp <- stamp
                cell.Why <- whyNow ()
                let! value = runBody cell

                if cell.CutOff then
                    return ended cell
                else
                    return! save cell value
        }

    and save (cell: Cell) (value: obj) : Etl<Outcome> =
        etl {
            let node = cell.Node
            let args = node.Deps.Length

            let trace: FeTL.Trace =
                { Inputs = Hash.combine (cell.Reads |> Seq.truncate args |> Seq.map (fun read -> read.Content))
                  Reads = cell.Reads.ToArray() }

            // After a cancellation the engine does not wait for the sink. A sink that continues gives a complete
            // output with its stamp, which is correct.
            let! (saved: obj, content: Hash) = (node.Ops.Save node.Slot trace value).WaitAsync token
            cell.Lap true
            do! writeLog cell trace content
            record cell Build (Some content)

            return
                { Content = Some content
                  Value = Run.ready saved
                  Failure = null }
        }

    /// Runs the code of a node as a callee, to its end or to the stop of the engine: the failure is then
    /// `Cutoff`, or the result is not used when the code caught that failure.
    and runBody (cell: Cell) : Etl<obj> =
        etl {
            let node = cell.Node
            token.ThrowIfCancellationRequested()
            cell.Mark <- Stopwatch.GetTimestamp()
            do! hold cell token
            cell.Lap false
            cell.Started <- true
            emit cell Started

            try
                let! (value: obj) =
                    Etl.perform (
                        Op.Call(fun context ->
                            cell.Strand <- context.Scheduler :?> Strand
                            node.Ops.Start cell)
                    )

                return value
            finally
                removeScratch cell
        }

    /// Starts code in a strand of its own.
    let start (code: Etl<obj>) : Task<obj> =
        let strand = Strand()
        strand.Current <- deferDynamic strand code.Code
        ThreadPool.UnsafeQueueUserWorkItem((fun (strand: Strand) -> drive strand), strand, false) |> ignore
        strand.Done.Task

    /// The code of a run or of a plan for one node: its value, or null when `load` is false. The failure of the
    /// node is the failure of this code.
    // Not in a `task { }`: the compiler would make the two one state machine.
    let rootOf (plan: PlanRun) (node: Node) (load: bool) : Etl<obj> =
        etl {
            let! outcome = outputOf null plan (Stopwatch.GetTimestamp()) node

            if not (isNull outcome.Failure) then
                raise outcome.Failure

            if load then
                return! outcome.Value.Value
            else
                return null
        }

    /// Gives the value of a parameter. Do this before the run reads the parameter.
    member _.Set(parameter: Node<'T>, value: 'T) : unit =
        if cells.ContainsKey parameter.Id then
            invalidOp $"The run read the parameter '{parameter.Name}' already. Make a new engine for a different value."

        parameters[parameter.Name] <- box value

    /// Plug point: the answer to an effect of type 'E, which code makes with `Etl.perform`. For a service that
    /// the code of a node uses, for example a connection to a database.
    /// The engine does not know what the handler reads. Put all that changes the output in the arguments of the
    /// node, or answer with `HandleRead`.
    member _.Handle<'E, 'R>(handler: 'E -> Task<'R>) : unit =
        let answer (effect: obj) : Task<obj> =
            task {
                let! answer = handler (unbox<'E> effect)
                return box answer
            }

        handlers[typeof<'E>] <- struct (answer, false)

    /// Plug point: the answer to an effect of type 'E, as a read of the node whose code makes the effect. The
    /// hash of the answer goes to the trace of the node: in a later run, the node builds when the handler gives
    /// a different answer. For data that the pipeline does not make, where a source is not convenient: a row of a
    /// table, the list of the objects below a prefix.
    /// The effect and the answer must be values that `Hash.ofValue` accepts. The engine asks the handler in each
    /// run that reads the node, also in a plan.
    member _.HandleRead<'E, 'R>(handler: 'E -> Task<'R>) : unit =
        let answer (effect: obj) : Task<obj> =
            task {
                let! answer = handler (unbox<'E> effect)
                return box answer
            }

        handlers[typeof<'E>] <- struct (answer, true)

    /// Builds a node in this run, also when its stamp is current. Do this before the run reads the node. If the
    /// build gives the same content, the nodes after it do not run.
    member _.Force(node: Node) : unit =
        if not node.IsStored then
            invalidArg "node" $"The node '{node}' has no sink. Only a node with a sink can be forced."

        if cells.ContainsKey node.Id then
            invalidOp $"The run read the node '{node}' already. Force it before the run reads it."

        forced[node.Id] <- ()

    /// The value of a node. Before that, the engine makes current the output of each node that the value is made
    /// from.
    member _.Run(node: Node<'T>) : Task<'T> =
        task {
            let! value = start (rootOf null node true)
            return unbox<'T> value
        }

    /// Makes the output of a node current, and does not load its value.
    member _.Ensure(node: Node) : Task<unit> =
        task {
            let! _ = start (rootOf null node false)
            return ()
        }

    /// What a run does for `root`, with each node before the nodes that read it. A plan builds nothing and
    /// writes nothing. It runs the sources. It runs the code of a node with no sink, and the code of a node that
    /// read nodes outside its arguments in its last build, up to a read whose content is not known: it then
    /// loads the values that this code gets.
    member _.Plan(root: Node) : Task<Step list> =
        let plan = PlanRun()

        task {
            let! _ = start (rootOf plan root false)
            return List.ofSeq plan.Steps
        }

    /// The steps that the run made until now, in the sequence of their end.
    member _.Steps: Step list = List.ofSeq steps

    /// The events of the run until now, in their sequence: the start of the code of a node, the end of a node
    /// with its step, and a failure. Read them while the run goes, or after it. `string event` is a line for a
    /// log: the time, the action, the node, the time of the code, and why the node builds.
    /// A plan adds events only for the sources: it runs them as a run does.
    member _.Events: RunEvent list = List.ofSeq events

    /// Attaches a handler that gets each event of the run at the time of the event, for example a logger:
    /// `engine.OnEvent(fun event -> printfn "%O" event)`. Attach it before the run: a handler does not get the
    /// events that occurred before. An engine can have more than one handler.
    /// The engine calls the handlers for one event at a time, in the sequence of `Events`, on the thread that
    /// makes the event. A node waits while a handler runs: a handler must be fast. The engine ignores the
    /// failure of a handler: a logger cannot stop a run.
    member _.OnEvent(handler: RunEvent -> unit) : unit =
        lock events (fun () -> listeners <- listeners @ [ handler ])

/// The graph of a pipeline: the nodes, and the arguments that are nodes.
module Graph =
    // `more` gives the nodes that a node is made from in addition to its arguments. The stack is a list: a long
    // chain of nodes must not be a deep recursion.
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

    /// Each node that `roots` are made from through their arguments, before the nodes that need it. The nodes
    /// that code reads outside its arguments are not in it: they are known only after the code ran.
    let nodes (roots: Node seq) : Node list = sorted roots (fun _ -> Seq.empty)

    /// The graph as a Mermaid flowchart. A node that is in `steps` shows its action: give the result of
    /// `Engine.Plan` or `Engine.Steps`, or an empty list for the graph of the arguments only. A node that the
    /// code of a step read outside its arguments has a dotted arrow to the node of that step.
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
