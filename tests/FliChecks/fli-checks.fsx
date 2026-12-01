// Checks of Fli for the plan .alta/plans/2026-12-01-process-and-http-nodes.md.
// Run: dotnet fsi tests/FliChecks/fli-checks.fsx      (Linux, with bash, head and sleep)
// Each check starts a small command through Fli and says what occurred. A command that must end in some
// milliseconds gets 5 seconds. Each child process has a marker in its command line, thus the script finds exactly
// that process.
#r "nuget: Fli, 1.1001.0"

open System
open System.Diagnostics
open System.IO
open System.Text
open System.Threading
open System.Threading.Tasks
open Fli

let marker () = "fetl-check-" + Guid.NewGuid().ToString("N").Substring(0, 8)

/// The ids of the processes whose command line has the marker.
let alive (mark: string) : int list =
    Directory.GetDirectories "/proc"
    |> Array.choose (fun folder ->
        match Int32.TryParse(Path.GetFileName folder) with
        | true, pid when pid <> Environment.ProcessId ->
            try
                let line = File.ReadAllText(Path.Combine(folder, "cmdline")).Replace('\000', ' ')
                if line.Contains mark then Some pid else None
            with _ ->
                None
        | _ -> None)
    |> List.ofArray

/// What a process does now: its state, and the system call that it waits in (1 is `write` on x86-64).
let state (pid: int) : string =
    try
        let status = File.ReadAllLines $"/proc/{pid}/status" |> Array.find (fun line -> line.StartsWith "State:")
        let call = (File.ReadAllText $"/proc/{pid}/syscall").Split(' ').[0]
        let name = (File.ReadAllText $"/proc/{pid}/comm").Trim()
        $"{name} (pid {pid}) {status.Replace('\t', ' ')}, in system call {call}"
    with cause ->
        $"pid {pid}: {cause.Message}"

/// The processes that a process started.
let children (pid: int) : int list =
    try
        (File.ReadAllText $"/proc/{pid}/task/{pid}/children").Split(' ', StringSplitOptions.RemoveEmptyEntries)
        |> Array.map int
        |> List.ofArray
    with _ ->
        []

let stop (mark: string) =
    for pid in alive mark do
        try
            Process.GetProcessById(pid).Kill()
        with _ ->
            ()

/// Runs `work` and says if it ended in 5 seconds.
let within (label: string) (mark: string) (work: unit -> string) =
    let watch = Stopwatch.StartNew()
    let task = Task.Run work

    let ended =
        try
            task.Wait(TimeSpan.FromSeconds 5.0)
        with _ ->
            true

    if not ended then
        printfn "  %-46s DID NOT END in 5 s" label

        for pid in alive mark do
            printfn "      %s" (state pid)

            for child in children pid do
                printfn "          its child: %s" (state child)

        stop mark
    elif task.IsFaulted then
        printfn "  %-46s raised %s after %d ms" label (task.Exception.GetBaseException().GetType().Name) watch.ElapsedMilliseconds
    else
        printfn "  %-46s ended in %d ms: %s" label watch.ElapsedMilliseconds task.Result

let lengths (o: Fli.Domain.Output) =
    $"exit code {o.ExitCode}, output {(defaultArg o.Text String.Empty).Length} characters, error output {(defaultArg o.Error String.Empty).Length} characters"

/// A command that writes `count` bytes to its output (1) or to its error output (2), and then ends.
let writes (mark: string) (count: int) (target: int) =
    cli {
        Exec "bash"
        Arguments [ "-c"; $"head -c {count} /dev/zero | tr '\\0' x >&{target}; : {mark}" ]
    }

printfn "Fli %s, .NET %s, %s" (typeof<Fli.Domain.Output>.Assembly.GetName().Version.ToString()) (string Environment.Version) (Environment.OSVersion.ToString())
printfn "The pipe of a process holds %s bytes on this system." (File.ReadAllText("/proc/sys/fs/pipe-max-size").Trim() |> fun max -> $"65536 (the default; the maximum is {max})")

printfn "\n1. Command.executeAsync, a process that writes to its output"

for count in [ 1_000; 65_536; 65_537; 1_000_000 ] do
    let mark = marker ()
    within $"{count} bytes" mark (fun () -> writes mark count 1 |> Command.executeAsync |> Async.RunSynchronously |> lengths)

printfn "\n2. Command.execute, a process that writes to its error output"

for count in [ 1_000; 65_536; 65_537; 1_000_000 ] do
    let mark = marker ()
    within $"{count} bytes" mark (fun () -> writes mark count 2 |> Command.execute |> lengths)

printfn "\n3. Command.execute, a process that writes to its output (for comparison)"

for count in [ 1_000_000 ] do
    let mark = marker ()
    within $"{count} bytes" mark (fun () -> writes mark count 1 |> Command.execute |> lengths)

printfn "\n4. Command.execute with a writer as Output (the way of the README for a stream): 10,000 lines of 100 characters"

// `StringBuilder` with no namespace is a case of a union of Fli.
let streamed (label: string) (script: string) =
    let mark = marker ()
    let text = System.Text.StringBuilder()

    within label mark (fun () ->
        let o =
            cli {
                Exec "bash"
                Arguments [ "-c"; $"{script}; : {mark}" ]
                Output(new StringWriter(text))
            }
            |> Command.execute

        let count (c: char) = text.ToString() |> Seq.filter (fun x -> x = c) |> Seq.length
        $"exit code {o.ExitCode}; the writer got {count 'x'} of 1000000 characters of the output and {count 'y'} of 1000000 of the error output")

let lines (c: char) = $"for i in $(seq 10000); do printf '%%0100d\\n' 0; done | tr 0 {c}"
streamed "to the output only" (lines 'x')
streamed "to the error output only" (lines 'y' + " >&2")
streamed "to the two, one after the other" (lines 'x' + "; " + lines 'y' + " >&2")
streamed "to the two at the same time" ("(" + lines 'x' + ") & (" + lines 'y' + " >&2); wait")

printfn "\n5. A cancellation. The command is `sleep 30`. The check looks for the process 2 s after the cancellation."

let sleeps (mark: string) = cli { Exec "bash"; Arguments [ "-c"; $"sleep 30; : {mark}" ] }

let cancelled (label: string) (start: string -> CancellationToken -> Task<Fli.Domain.Output>) =
    let mark = marker ()
    use source = new CancellationTokenSource()
    let watch = Stopwatch.StartNew()
    let work = start mark source.Token
    Thread.Sleep 500
    source.Cancel()

    let result =
        try
            if work.Wait(TimeSpan.FromSeconds 4.0) then "returned a result" else "still waits after 4 s"
        with cause ->
            $"raised {cause.GetBaseException().GetType().Name} after {watch.ElapsedMilliseconds} ms"

    Thread.Sleep 2000
    let left = alive mark
    printfn "  %-46s %s" label result

    if left.IsEmpty then
        printfn "      the process is stopped"
    else
        for pid in left do
            printfn "      STILL RUNS: %s" (state pid)

    stop mark

cancelled "a token as the argument of executeAsync" (fun mark token -> Async.StartAsTask(Command.executeAsync(sleeps mark, token)))
cancelled "only the token of the async" (fun mark token -> Async.StartAsTask(Command.executeAsync(sleeps mark), cancellationToken = token))

printfn "\n6. CancelAfter 500 in the description, with executeAsync"

do
    let mark = marker ()
    let watch = Stopwatch.StartNew()

    let result =
        try
            cli {
                Exec "bash"
                Arguments [ "-c"; $"sleep 30; : {mark}" ]
                CancelAfter 500
            }
            |> Command.executeAsync
            |> Async.RunSynchronously
            |> lengths
        with cause ->
            $"raised {cause.GetBaseException().GetType().Name} after {watch.ElapsedMilliseconds} ms"

    Thread.Sleep 2000
    printfn "  %-46s %s" "sleep 30 with CancelAfter 500" result

    match alive mark with
    | [] -> printfn "      the process is stopped"
    | left ->
        for pid in left do
            printfn "      STILL RUNS: %s" (state pid)

    stop mark

// A check that did not end keeps a thread: end the script now.
exit 0
