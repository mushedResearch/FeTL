namespace FeTL

open System
open System.Collections.Concurrent
open System.Collections.Generic
open System.Diagnostics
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
    /// The output is current: the code does not run.
    | Reuse
    /// Runs the code and keeps the result in the sink.
    | Build
    /// Runs the code of a node that has no sink.
    | Compute
    /// Only in a plan: the output exists, and a node before it builds. The node builds only if the content of
    /// that node changes.
    | Unknown

/// A node in a plan or in a run.
type Step =
    {
        Node: Node
        Action: Action
        /// The hash of the content of the output. In a plan, a node that builds has no content yet.
        Content: Hash option
        /// The time of the code and of the sink. It is 0 in a plan.
        Seconds: float
    }

/// The failure of the code or of the sink of a node. `InnerException` is the cause.
type NodeFailedException(node: Node, cause: exn) =
    inherit Exception($"The node '{node}' failed: {cause.Message}", cause)
    member _.Node = node

/// The output of a node in a run: its content hash, and its value if the run built it.
type internal Output = { Content: Hash; Built: obj option }

/// One run of a pipeline. An engine reads each source one time and keeps each value that it got: make a new
/// engine to read the sources again.
/// `maxParallel` is the largest number of nodes whose code runs at the same time. Code that waits for a task or
/// for a different node is not in that number.
/// `log`, when given, gets one JSON file for each output that the run builds: the name, the arguments and the
/// content hashes of the nodes that the output is made from.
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
    let handlers = ConcurrentDictionary<Type, obj -> Task<obj>>()
    let steps = ConcurrentQueue<Step>()

    // One entry for each id: two equal nodes are one node for the run, and its code runs one time.
    let outputs = ConcurrentDictionary<Hash, Lazy<Task<Output>>>()
    let values = ConcurrentDictionary<Hash, Lazy<Task<obj>>>()

    let once (table: ConcurrentDictionary<Hash, Lazy<Task<'R>>>) (node: Node) (make: unit -> Task<'R>) : Task<'R> =
        table.GetOrAdd(node.Id, (fun _ -> lazy (make ()))).Value

    let record (node: Node) (action: Action) (content: Hash) (seconds: float) =
        steps.Enqueue
            { Node = node
              Action = action
              Content = Some content
              Seconds = seconds }

    // The failure of a node stays the failure of that node in each node that needs it. A cancellation is not
    // the failure of a node.
    let failureOf (node: Node) (cause: exn) : exn =
        match cause with
        | :? NodeFailedException -> cause
        | :? OperationCanceledException when token.IsCancellationRequested -> cause
        | _ -> NodeFailedException(node, cause)

    let handlerOf (effect: obj) : (obj -> Task<obj>) option =
        // A case of a union has a type of its own, below the type of the union.
        let mutable effectType = effect.GetType()
        let mutable handler = Unchecked.defaultof<obj -> Task<obj>>

        while not (isNull effectType) && not (handlers.TryGetValue(effectType, &handler)) do
            effectType <- effectType.BaseType

        if isNull effectType then None else Some handler

    let checkDeclared (node: Node) (dep: Node) =
        if not (node.Deps |> Array.exists (fun declared -> declared.Id = dep.Id)) then
            invalidOp
                $"The node '{node}' needs the node '{dep}', which is not in its arguments. Add '{dep.Name}' to the arguments of '{node.Name}': the engine runs a node again only for a change in its arguments."

    let writeLog (node: Node) (inputs: Hash) (content: Hash) (deps: (Node * Hash * obj)[]) (seconds: float) : Task =
        match log with
        | None -> Task.CompletedTask
        | Some store ->
            store.Write(
                "_fetl/" + node.Slot.Path "json",
                fun stream ->
                    use writer = new Utf8JsonWriter(stream, JsonWriterOptions(Indented = true))
                    writer.WriteStartObject()
                    writer.WriteString("name", node.Name)
                    writer.WriteNumber("version", node.Version)
                    writer.WriteString("id", node.Id.Value)
                    writer.WriteString("args", node.Args)
                    writer.WriteString("inputs", inputs.Value)
                    writer.WriteString("content", content.Value)
                    writer.WriteString("built", DateTime.UtcNow.ToString "O")
                    writer.WriteNumber("seconds", seconds)
                    writer.WriteStartArray "deps"

                    for dep, depContent, value in deps do
                        writer.WriteStartObject()
                        writer.WriteString("name", dep.Name)
                        writer.WriteString("id", dep.Id.Value)
                        writer.WriteString("content", depContent.Value)

                        // The value of a source is small. It says why the content is different: the value of a
                        // parameter, the size and the time of a file.
                        if dep.IsSource then
                            let text = Hash.canonical value
                            writer.WriteString("value", (if text.Length > 500 then text.Substring(0, 500) else text))

                        writer.WriteEndObject()

                    writer.WriteEndArray()
                    writer.WriteEndObject()
                    writer.Flush()
                    Task.CompletedTask
            )
            :> Task

    /// Makes the output of a node current, and gives its content hash.
    /// The engine does this for each node in the arguments first. Then, for a stored node, it compares the hash
    /// of their content hashes with the stamp of the output: the code runs only if they are different.
    let rec outputOf (node: Node) : Task<Output> =
        once outputs node (fun () ->
            task {
                let! deps = Task.WhenAll(Array.map outputOf node.Deps)
                let contents = deps |> Array.map (fun dep -> dep.Content)

                if node.IsSource then
                    let watch = Stopwatch.StartNew()
                    let! value = valueOf node

                    let content =
                        try
                            Hash.ofValue value
                        with cause ->
                            raise (failureOf node cause)

                    record node Probe content watch.Elapsed.TotalSeconds
                    return { Content = content; Built = None }
                elif not node.IsStored then
                    // The code does not run for this hash: a node with no sink changes when a node before it
                    // changes.
                    let content =
                        Hash.combine (seq {
                            node.Id
                            yield! contents
                        })

                    return { Content = content; Built = None }
                else
                    try
                        let inputs = Hash.combine contents
                        let! stamp = (node.Ops.Stamp node.Slot).WaitAsync token

                        match stamp with
                        | Some stamp when stamp.Inputs = inputs ->
                            record node Reuse stamp.Content 0.0
                            return { Content = stamp.Content; Built = None }
                        | _ ->
                            let watch = Stopwatch.StartNew()
                            let! result = run node
                            // After a cancellation the engine does not wait for the sink. A sink that
                            // continues gives a complete output with its stamp, which is correct.
                            let! saved, content = (node.Ops.Save node.Slot inputs result).WaitAsync token

                            if log.IsSome then
                                let! logged = Task.WhenAll(Array.map logged node.Deps)
                                do! writeLog node inputs content logged watch.Elapsed.TotalSeconds

                            record node Build content watch.Elapsed.TotalSeconds
                            return { Content = content; Built = Some saved }
                    with cause ->
                        return raise (failureOf node cause)
            })

    and logged (dep: Node) : Task<Node * Hash * obj> =
        task {
            let! output = outputOf dep

            if dep.IsSource then
                let! value = valueOf dep
                return dep, output.Content, value
            else
                return dep, output.Content, null
        }

    and valueOf (node: Node) : Task<obj> =
        once values node (fun () ->
            task {
                if node.IsSource then
                    return! run node
                elif node.IsStored then
                    let! output = outputOf node

                    match output.Built with
                    | Some value -> return value
                    | None ->
                        try
                            return! (node.Ops.Load node.Slot).WaitAsync token
                        with cause ->
                            return raise (failureOf node cause)
                else
                    let! output = outputOf node
                    let watch = Stopwatch.StartNew()
                    let! value = run node
                    record node Compute output.Content watch.Elapsed.TotalSeconds
                    return value
            })

    /// Runs the code of a node to its end. The code is a frame of EffectfulCode: it runs until it waits for an
    /// effect, the engine answers the effect, and the code continues.
    and run (node: Node) : Task<obj> =
        // `Task.Run`: the nodes in the arguments of one node then start on different threads.
        Task.Run<obj>(fun () ->
            task {
                // The scratch folder is made when the code asks for it the first time.
                let scratch = lazy (scratchOf node)

                try
                    token.ThrowIfCancellationRequested()
                    // A scheduler is the context of a frame. The engine does not use its loop: an answer can be
                    // a task, and that loop does not wait for a task.
                    let frame = node.Ops.Start(Scheduler())
                    let mutable result: obj = null
                    let mutable running = true

                    while running do
                        // This wait has no token: code that got a cancellation must make its next step, which
                        // runs its `finally` blocks.
                        do! gate.WaitAsync()

                        try
                            frame.MoveNext()
                        finally
                            gate.Release() |> ignore

                        if frame.IsDone then
                            result <- frame.Value
                            running <- false
                        else
                            // A failure of the answer is raised in the code, at the place of the effect.
                            let mutable failure: exn = null

                            try
                                let! answer = (answer node scratch frame.Value).WaitAsync token
                                frame.Resume answer
                            with cause ->
                                failure <- cause

                            if not (isNull failure) then
                                frame.Fail failure

                    removeScratch scratch
                    return result
                with cause ->
                    removeScratch scratch
                    return raise (failureOf node cause)
            })

    and removeScratch (scratch: Lazy<string>) =
        if scratch.IsValueCreated then
            try
                Directory.Delete(scratch.Value, true)
            with _ ->
                // A file that a process holds stays. It has no effect on a result.
                ()

    and answer (node: Node) (scratch: Lazy<string>) (effect: obj) : Task<obj> =
        match effect with
        | :? Effect as effect ->
            match effect with
            | Effect.Need dep ->
                checkDeclared node dep
                valueOf dep
            | Effect.NeedAll(deps, pack) ->
                Array.iter (checkDeclared node) deps

                task {
                    let! values = Task.WhenAll(Array.map valueOf deps)
                    return pack values
                }
            | Effect.Await source -> source
            | Effect.Start start -> start token
            | Effect.Slot -> Task.FromResult(box node.Slot)
            | Effect.Scratch -> Task.FromResult(box scratch.Value)
            | Effect.Workspace -> Task.FromResult(box (workspaceOf node))
            | Effect.Param name ->
                // A parameter is a source, thus its value is the content of a node in the arguments. A different
                // node that reads the parameter directly would not run again for a new value.
                if not node.IsSource || node.Name <> name then
                    invalidOp $"The node '{node}' cannot read the parameter '{name}'. Put the node of the parameter in its arguments."

                match parameters.TryGetValue name with
                | true, value -> Task.FromResult value
                | _ -> invalidOp $"The parameter '{name}' has no value. Give it a value with Engine.Set before the run."
        | null -> raise (UnhandledEffect "null")
        | _ ->
            match handlerOf effect with
            | Some handler -> handler effect
            | None -> raise (UnhandledEffect(effect.GetType().Name))

    /// Gives the value of a parameter. Do this before the run reads the parameter.
    member _.Set(parameter: Node<'T>, value: 'T) : unit =
        if values.ContainsKey parameter.Id then
            invalidOp $"The run read the parameter '{parameter.Name}' already. Make a new engine for a different value."

        parameters[parameter.Name] <- box value

    /// Plug point: the answer to an effect of type 'E, which code makes with `Etl.perform`. For a service that
    /// the code of a node uses, for example a connection to a database.
    /// The engine does not know what the handler reads. Put all that changes the output in the arguments of the node.
    member _.Handle<'E, 'R>(handler: 'E -> Task<'R>) : unit =
        handlers[typeof<'E>] <-
            fun effect ->
                task {
                    let! answer = handler (unbox<'E> effect)
                    return box answer
                }

    /// The value of a node. Before that, the engine makes current the output of each node that the value is made
    /// from.
    member _.Run(node: Node<'T>) : Task<'T> =
        task {
            let! value = valueOf node
            return unbox<'T> value
        }

    /// Makes the output of a node current, and does not load its value.
    member _.Ensure(node: Node) : Task<unit> =
        task {
            let! _ = outputOf node
            return ()
        }

    /// What a run does for `root`, with each node before the nodes that need it. A plan runs only the sources.
    member _.Plan(root: Node) : Task<Step list> =
        let contents = Dictionary<Hash, Hash option>()
        let actions = Dictionary<Hash, Action>()
        let sorted = ResizeArray<Node>()

        // The content hash of a node, or nothing when it is known only after a node builds.
        let rec visit (node: Node) : Task<Hash option> =
            task {
                if contents.ContainsKey node.Id then
                    return contents[node.Id]
                else
                    let inputs = ResizeArray<Hash>()
                    let mutable known = true

                    for dep in node.Deps do
                        match! visit dep with
                        | Some content -> inputs.Add content
                        | None -> known <- false

                    let mutable content = None

                    if node.IsSource then
                        let! output = outputOf node
                        actions[node.Id] <- Probe
                        content <- Some output.Content
                    elif not node.IsStored then
                        if known then
                            content <-
                                Some(
                                    Hash.combine (seq {
                                        node.Id
                                        yield! inputs
                                    })
                                )
                    else
                        let! stamp = node.Ops.Stamp node.Slot

                        match stamp with
                        | Some stamp when known && stamp.Inputs = Hash.combine inputs ->
                            actions[node.Id] <- Reuse
                            content <- Some stamp.Content
                        | Some _ when not known -> actions[node.Id] <- Unknown
                        | _ -> actions[node.Id] <- Build

                    contents[node.Id] <- content
                    sorted.Add node
                    return content
            }

        // The code of a node with no sink runs only when a different node, or the caller, gets its value.
        let needed = HashSet<Hash>()

        let rec need (node: Node) =
            if needed.Add node.Id && not node.IsSource && not node.IsStored then
                actions[node.Id] <- Compute
                Array.iter need node.Deps

        task {
            let! _ = visit root
            need root

            for node in sorted do
                match actions.TryGetValue node.Id with
                | true, (Build | Unknown) -> Array.iter need node.Deps
                | _ -> ()

            return
                [ for node in sorted do
                      match actions.TryGetValue node.Id with
                      | true, action ->
                          { Node = node
                            Action = action
                            Content = contents[node.Id]
                            Seconds = 0.0 }
                      | _ -> () ]
        }

    /// The steps that the run made until now, in the sequence of their end.
    member _.Steps: Step list = List.ofSeq steps

/// The graph of a pipeline: the nodes, and the arguments that are nodes.
module Graph =
    /// Each node that `roots` are made from, before the nodes that need it.
    let nodes (roots: Node seq) : Node list =
        let seen = HashSet<Hash>()
        let sorted = ResizeArray<Node>()

        let rec visit (node: Node) =
            if seen.Add node.Id then
                Array.iter visit node.Deps
                sorted.Add node

        Seq.iter visit roots
        List.ofSeq sorted

    /// The graph as a Mermaid flowchart. A node that is in `steps` shows its action: give the result of
    /// `Engine.Plan` or `Engine.Steps`, or an empty list for the graph only.
    let mermaid (roots: Node seq) (steps: Step seq) : string =
        let all = nodes roots
        let index = all |> List.mapi (fun i node -> node.Id, i) |> dict
        let actions = Dictionary<Hash, Action>()

        for step in steps do
            actions[step.Node.Id] <- step.Action

        let text = StringBuilder("flowchart LR\n")

        for node in all do
            let lines =
                [ node.Name
                  if node.Label <> "" then
                      node.Label
                  match actions.TryGetValue node.Id with
                  | true, action -> $"({action})".ToLowerInvariant()
                  | _ -> () ]

            let shape = if node.IsSource then ("([", "])") elif node.IsStored then ("[", "]") else ("(", ")")
            let joined = String.concat "<br/>" lines
            text.Append($"    n{index[node.Id]}{fst shape}\"{joined}\"{snd shape}\n") |> ignore

        for node in all do
            for dep in node.Deps do
                text.Append($"    n{index[dep.Id]} --> n{index[node.Id]}\n") |> ignore

        text.ToString()
