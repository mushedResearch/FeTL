namespace FeTL

open System
open System.Diagnostics
open System.IO
open System.Runtime.InteropServices
open System.Text
open System.Threading
open System.Threading.Tasks

/// The result of a process that ended.
type ProcessOutput =
    { ExitCode: int
      /// The lines of standard output joined with `\n`.
      Text: string
      /// The lines of standard error joined with `\n`.
      Error: string }

/// A process ended with an exit code that the node does not accept.
type ProcessFailedException(command: string, output: ProcessOutput) =
    inherit Exception(ProcessFailedException.Describe(command, output))
    member _.Command = command
    member _.Output = output

    static member private Describe(command: string, output: ProcessOutput) : string =
        let source = if output.Error <> "" then output.Error else output.Text
        let lines = source.Split '\n'
        let last = lines |> Array.skip (max 0 (lines.Length - 20)) |> String.concat "\n"
        $"The process ended with the exit code {output.ExitCode}: {command}\n{last}".TrimEnd()

/// The shell used by `Proc.Shell` and `Proc.shellSpec`.
type Shell =
    | Sh
    | Bash
    | Zsh
    | Cmd
    | PowerShell
    | Pwsh
    | Wsl
    | Custom of program: string * flag: string

/// What FeTL needs to launch a process.
type ProcessSpec =
    { Program: string
      /// Passed individually via `ProcessStartInfo.ArgumentList` with no shell splitting.
      Arguments: string list
      /// Raw argument line passed via `ProcessStartInfo.Arguments` when set.
      ArgumentText: string option
      /// Working directory; when `None`, `Proc.Run` uses the node's scratch folder.
      WorkingDirectory: string option
      Environment: (string * string) list
      /// Standard input line written to the process before closing stdin.
      Input: string option
      Encoding: Encoding option
      /// Maximum runtime before FeTL kills the process tree and raises `TimeoutException`.
      Timeout: TimeSpan option }

module internal Launch =
    let commandText (spec: ProcessSpec) : string =
        String.concat " " (spec.Program :: spec.Arguments @ Option.toList spec.ArgumentText)

    let ofShell (shell: Shell) (command: string) (workingDirectory: string option) (environment: (string * string) list) (input: string option) (encoding: Encoding option) (timeout: TimeSpan option) : ProcessSpec =
        let program, arguments, text =
            match shell with
            | Sh -> "sh", [ "-c"; command ], None
            | Bash -> "bash", [ "-c"; command ], None
            | Zsh -> "zsh", [ "-c"; command ], None
            | Custom(shellProg, flag) -> shellProg, [ flag; command ], None
            | Cmd -> "cmd.exe", [], Some((if input.IsNone then "/c " else "/k ") + command)
            | PowerShell -> "powershell.exe", [], Some("-Command " + command)
            | Pwsh ->
                (if RuntimeInformation.IsOSPlatform OSPlatform.Windows then "pwsh.exe" else "pwsh"), [], Some("-Command " + command)
            | Wsl -> "wsl.exe", [], Some("-- " + command)

        { Program = program
          Arguments = arguments
          ArgumentText = text
          WorkingDirectory = workingDirectory
          Environment = environment
          Input = input
          Encoding = encoding
          Timeout = timeout }

    /// Reads one redirected stream until EOF or `ct` cancellation. Each reader owns its own `StringBuilder`.
    let private readStream (reader: StreamReader) (onLine: string -> unit) (ct: CancellationToken) : Task<string> =
        task {
            let text = StringBuilder()
            let mutable more = true
            let mutable first = true

            try
                while more do
                    let! line = reader.ReadLineAsync(ct)

                    if isNull line then
                        more <- false
                    else
                        if not first then
                            text.Append '\n' |> ignore

                        text.Append line |> ignore
                        first <- false
                        onLine line
            with
            | :? OperationCanceledException -> ()
            | :? ObjectDisposedException -> ()

            return text.ToString()
        }

    /// Starts the process, drains stdout/stderr concurrently, and waits for exit.
    /// Cancellation and timeout kill the entire process tree.
    let run (spec: ProcessSpec) (accepts: int -> bool) (onLine: (string -> unit) option) (token: CancellationToken) : Task<ProcessOutput> =
        task {
            token.ThrowIfCancellationRequested()
            let text = commandText spec
            let info = ProcessStartInfo(spec.Program)

            match spec.ArgumentText with
            | Some raw -> info.Arguments <- raw
            | None -> List.iter info.ArgumentList.Add spec.Arguments

            info.UseShellExecute <- false
            info.CreateNoWindow <- true
            info.RedirectStandardInput <- true
            info.RedirectStandardOutput <- true
            info.RedirectStandardError <- true
            spec.WorkingDirectory |> Option.iter (fun folder -> info.WorkingDirectory <- folder)

            for name, value in spec.Environment do
                info.Environment[name] <- value

            match spec.Encoding with
            | Some encoding ->
                info.StandardInputEncoding <- encoding
                info.StandardOutputEncoding <- encoding
                info.StandardErrorEncoding <- encoding
            | None -> ()

            use proc = new Process(StartInfo = info)
            proc.Start() |> ignore

            let stop () =
                try
                    proc.Kill true
                with _ ->
                    ()

            use timeout = new CancellationTokenSource()
            use _onCancellation = token.Register stop
            use _onTimeout = timeout.Token.Register stop
            spec.Timeout |> Option.iter timeout.CancelAfter

            let notify =
                match onLine with
                | Some callback ->
                    let gate = obj ()
                    fun line -> lock gate (fun () -> callback line)
                | None -> ignore

            use readerCts = new CancellationTokenSource()
            let stdoutTask = readStream proc.StandardOutput notify readerCts.Token
            let stderrTask = readStream proc.StandardError notify readerCts.Token

            try
                match spec.Input with
                | Some input -> do! proc.StandardInput.WriteLineAsync input
                | None -> ()

                proc.StandardInput.Close()
            with :? IOException ->
                ()

            do! proc.WaitForExitAsync()

            // Cancel lingering readers only if the process was stopped by cancellation or timeout.
            if token.IsCancellationRequested || timeout.IsCancellationRequested then
                readerCts.Cancel()

            let! outText = stdoutTask
            let! errText = stderrTask

            token.ThrowIfCancellationRequested()

            if timeout.IsCancellationRequested then
                let ms = int spec.Timeout.Value.TotalMilliseconds
                raise (TimeoutException $"The process did not end in {ms} ms and FeTL stopped it: {text}")

            let output =
                { ExitCode = proc.ExitCode
                  Text = outText
                  Error = errText }

            if not (accepts output.ExitCode) then
                raise (ProcessFailedException(text, output))

            return output
        }

/// Nodes and effects that run external processes.
[<AbstractClass; Sealed>]
type Proc private () =
    static let defaultShell () =
        if RuntimeInformation.IsOSPlatform OSPlatform.Windows then Cmd else Sh

    /// Builds a `ProcessSpec` for an executable.
    static member Spec
        (
            program: string,
            ?arguments: string list,
            ?argumentText: string,
            ?workingDirectory: string,
            ?environment: (string * string) list,
            ?input: string,
            ?encoding: Encoding,
            ?timeout: TimeSpan
        ) : ProcessSpec =
        { Program = program
          Arguments = defaultArg arguments []
          ArgumentText = argumentText
          WorkingDirectory = workingDirectory
          Environment = defaultArg environment []
          Input = input
          Encoding = encoding
          Timeout = timeout }

    /// Builds a `ProcessSpec` for a shell command.
    static member ShellSpec
        (
            command: string,
            ?shell: Shell,
            ?workingDirectory: string,
            ?environment: (string * string) list,
            ?input: string,
            ?encoding: Encoding,
            ?timeout: TimeSpan
        ) : ProcessSpec =
        Launch.ofShell (defaultArg shell (defaultShell ())) command workingDirectory (defaultArg environment []) input encoding timeout

    /// Runs `spec` and waits for exit. Defaults `WorkingDirectory` to the node's scratch folder when unset.
    static member Run(spec: ProcessSpec, ?okExitCodes: int list, ?onLine: string -> unit) : Etl<ProcessOutput> =
        let accepted = defaultArg okExitCodes [ 0 ]

        etl {
            let! token = Etl.cancellationToken

            let! folder =
                match spec.WorkingDirectory with
                | Some folder -> etl { return folder }
                | None -> Etl.scratch

            return! Launch.run { spec with WorkingDirectory = Some folder } (fun code -> List.contains code accepted) onLine token
        }

    /// Runs an executable directly without constructing a `ProcessSpec`.
    static member Run
        (
            program: string,
            ?arguments: string list,
            ?argumentText: string,
            ?workingDirectory: string,
            ?environment: (string * string) list,
            ?input: string,
            ?encoding: Encoding,
            ?timeout: TimeSpan,
            ?okExitCodes: int list,
            ?onLine: string -> unit
        ) : Etl<ProcessOutput> =
        let spec =
            Proc.Spec(
                program,
                ?arguments = arguments,
                ?argumentText = argumentText,
                ?workingDirectory = workingDirectory,
                ?environment = environment,
                ?input = input,
                ?encoding = encoding,
                ?timeout = timeout
            )

        Proc.Run(spec, ?okExitCodes = okExitCodes, ?onLine = onLine)

    /// Runs a shell command directly.
    static member Shell
        (
            command: string,
            ?shell: Shell,
            ?workingDirectory: string,
            ?environment: (string * string) list,
            ?input: string,
            ?encoding: Encoding,
            ?timeout: TimeSpan,
            ?okExitCodes: int list,
            ?onLine: string -> unit
        ) : Etl<ProcessOutput> =
        let spec =
            Proc.ShellSpec(
                command,
                ?shell = shell,
                ?workingDirectory = workingDirectory,
                ?environment = environment,
                ?input = input,
                ?encoding = encoding,
                ?timeout = timeout
            )

        Proc.Run(spec, ?okExitCodes = okExitCodes, ?onLine = onLine)

    /// A source: the first non-empty line written by `program` with `arguments` (e.g. `[ "--version" ]`).
    static member Version(program: string, arguments: string list) : Node<string> =
        let spec = Proc.Spec(program, arguments = arguments)

        Etl.source "tool-version" (program, arguments) (etl {
            let! token = Etl.cancellationToken
            let! output = Launch.run spec (fun _ -> true) None token
            let lines = (output.Text + "\n" + output.Error).Split('\n', StringSplitOptions.RemoveEmptyEntries ||| StringSplitOptions.TrimEntries)

            if lines.Length = 0 then
                invalidOp $"The tool wrote no version: {Launch.commandText spec}"

            return lines[0]
        })
