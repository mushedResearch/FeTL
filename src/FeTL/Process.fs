namespace FeTL

open System
open System.Diagnostics
open System.IO
open System.Runtime.InteropServices
open System.Text
open System.Threading
open System.Threading.Tasks

// Fli describes a command: `cli { Exec "git"; Arguments [ "status" ] }`. FeTL reads that description and starts
// the process with the code of this file. It does not call `Fli.Command.execute` or `Fli.Command.executeAsync`:
// they do not end for a process with much output, and they do not stop a process after a cancellation
// (tests/FliChecks/fli-checks.fsx shows the two).
// The names of Fli are written with their namespace: `open Fli` gives names such as `StringBuilder` and `File` a
// different meaning.

/// The result of a process that ended.
type ProcessOutput =
    {
        ExitCode: int
        /// The lines of the output, with `\n` between them.
        Text: string
        /// The lines of the error output, with `\n` between them.
        Error: string
    }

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

/// What the system needs to start a process: the content of a description of Fli that FeTL applies.
type internal Launch =
    {
        Program: string
        /// Each item is one argument of the program: the system gets it with no change.
        Arguments: string list
        /// The arguments as one text, when the author gave a text or when the shell reads the text itself.
        ArgumentText: string option
        Folder: string option
        Environment: (string * string) list
        Input: string option
        Encoding: Encoding option
        /// The longest time of the process, in milliseconds.
        Timeout: int option
        /// The command, for a message.
        Text: string
    }

module internal Launch =
    let private refuse (name: string) (isSet: bool) =
        if isSet then
            invalidArg "command" $"FeTL does not apply '{name}' of a description of Fli. Remove it from the description."

    let ofExec (context: Fli.Domain.ExecContext) : Launch =
        let config = context.config
        refuse "Verb" config.Verb.IsSome
        refuse "UserName" config.UserName.IsSome
        refuse "Credentials" config.Credentials.IsSome
        refuse "WindowStyle" config.WindowStyle.IsSome
        refuse "Output" config.Output.IsSome

        let arguments, text =
            match config.Arguments with
            // The union and one of its cases have the same name, thus the cases are written with the module only.
            | Some(Fli.Domain.ArgumentList(Some items)) -> List.ofArray items, None
            | Some(Fli.Domain.Arguments(Some text)) -> [], Some text
            | _ -> [], None

        { Program = config.Program
          Arguments = arguments
          ArgumentText = text
          Folder = config.WorkingDirectory
          Environment = defaultArg config.EnvironmentVariables []
          Input = config.Input
          Encoding = config.Encoding
          Timeout = config.CancelAfter
          Text = String.concat " " (config.Program :: arguments @ Option.toList text) }

    let ofShell (context: Fli.Domain.ShellContext) : Launch =
        let config = context.config
        refuse "WindowStyle" config.WindowStyle.IsSome
        refuse "Output" config.Output.IsSome
        let command = defaultArg config.Command ""

        // The program of each shell and the argument before the command, as in Fli.
        // A POSIX shell gets the command as one argument, thus quotation marks in the command stay as they are.
        // The other shells read the text of the command line with their own rules.
        let program, arguments, text =
            match config.Shell with
            | Fli.Domain.Shells.SH -> "sh", [ "-c"; command ], None
            | Fli.Domain.Shells.BASH -> "bash", [ "-c"; command ], None
            | Fli.Domain.Shells.ZSH -> "zsh", [ "-c"; command ], None
            | Fli.Domain.Shells.CUSTOM(shell, flag) -> shell, [ flag; command ], None
            | Fli.Domain.Shells.CMD -> "cmd.exe", [], Some((if config.Input.IsNone then "/c " else "/k ") + command)
            | Fli.Domain.Shells.PS -> "powershell.exe", [], Some("-Command " + command)
            | Fli.Domain.Shells.PWSH ->
                (if RuntimeInformation.IsOSPlatform OSPlatform.Windows then "pwsh.exe" else "pwsh"), [], Some("-Command " + command)
            | Fli.Domain.Shells.WSL -> "wsl.exe", [], Some("-- " + command)

        { Program = program
          Arguments = arguments
          ArgumentText = text
          Folder = config.WorkingDirectory
          Environment = defaultArg config.EnvironmentVariables []
          Input = config.Input
          Encoding = config.Encoding
          Timeout = config.CancelAfter
          Text = String.concat " " (program :: arguments @ Option.toList text) }

    /// Reads one stream of the process to its end. Each of the two streams has its own reader, and the two
    /// readers run while the process runs: a process with much output does not wait for a reader.
    let private read (reader: StreamReader) (text: StringBuilder) (onLine: string -> unit) : Task =
        task {
            let mutable more = true
            let mutable first = true

            while more do
                let! line = reader.ReadLineAsync()

                if isNull line then
                    more <- false
                else
                    lock text (fun () ->
                        if not first then
                            text.Append '\n' |> ignore

                        text.Append line |> ignore)

                    first <- false
                    onLine line
        }

    /// Starts the process and waits for its end. `accepts` says if an exit code is a success.
    /// A cancellation and the end of the time of the process stop the process and each process that it started.
    let run (launch: Launch) (accepts: int -> bool) (onLine: (string -> unit) option) (token: CancellationToken) : Task<ProcessOutput> =
        task {
            let info = ProcessStartInfo(launch.Program)

            match launch.ArgumentText with
            | Some text -> info.Arguments <- text
            | None -> List.iter info.ArgumentList.Add launch.Arguments

            info.UseShellExecute <- false
            info.CreateNoWindow <- true
            info.RedirectStandardInput <- true
            info.RedirectStandardOutput <- true
            info.RedirectStandardError <- true
            launch.Folder |> Option.iter (fun folder -> info.WorkingDirectory <- folder)

            for name, value in launch.Environment do
                info.Environment[name] <- value

            match launch.Encoding with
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
                    // The process ended already.
                    ()

            use timeout = new CancellationTokenSource()
            use _onCancellation = token.Register stop
            use _onTimeout = timeout.Token.Register stop
            launch.Timeout |> Option.iter timeout.CancelAfter

            // One lock for the two readers: `onLine` gets one line at a time.
            let gate = obj ()

            let notify =
                match onLine with
                | Some onLine -> fun line -> lock gate (fun () -> onLine line)
                | None -> ignore

            let text = StringBuilder()
            let error = StringBuilder()
            let readers = Task.WhenAll(read proc.StandardOutput text notify, read proc.StandardError error notify)

            try
                // As Fli: the text of the input and a line end. The input always ends, thus a tool that reads
                // its input does not wait.
                match launch.Input with
                | Some input -> do! proc.StandardInput.WriteLineAsync input
                | None -> ()

                proc.StandardInput.Close()
            with :? IOException ->
                // The process did not read its input.
                ()

            do! proc.WaitForExitAsync()

            try
                // A process that the tool started, and that the stop did not find, can keep a stream open.
                do! readers.WaitAsync(TimeSpan.FromSeconds 5.0)
            with :? TimeoutException ->
                ()

            token.ThrowIfCancellationRequested()

            if timeout.IsCancellationRequested then
                raise (TimeoutException $"The process did not end in {launch.Timeout.Value} ms and FeTL stopped it: {launch.Text}")

            let output =
                { ExitCode = proc.ExitCode
                  Text = lock text (fun () -> text.ToString())
                  Error = lock error (fun () -> error.ToString()) }

            if not (accepts output.ExitCode) then
                raise (ProcessFailedException(launch.Text, output))

            return output
        }

/// Nodes and code that start a process. A description of Fli (`cli { ... }`) says what to start.
[<AbstractClass; Sealed>]
type Proc private () =
    static member private RunLaunch(launch: Launch, okExitCodes: int list option, onLine: (string -> unit) option) : Etl<ProcessOutput> =
        let accepted = defaultArg okExitCodes [ 0 ]

        etl {
            let! token = Etl.cancellationToken

            // The folder of the process is the scratch folder of the node, if the description gives none.
            let! folder =
                match launch.Folder with
                | Some folder -> etl { return folder }
                | None -> Etl.scratch

            return! Launch.run { launch with Folder = Some folder } (fun code -> List.contains code accepted) onLine token
        }

    /// Starts a program and waits for its end. The result has the exit code, the output and the error output.
    /// `okExitCodes` are the exit codes that are a success: 0 if it is not given. A different exit code is a
    /// `ProcessFailedException`. `onLine` gets each line of the output and of the error output while the process
    /// runs.
    /// A cancellation of the run stops the process and each process that it started. `CancelAfter` of the
    /// description does the same after its time, and the result is then a `TimeoutException`.
    /// FeTL does not apply `Verb`, `UserName`, `Credentials`, `WindowStyle` and `Output` of a description: a
    /// description with one of them is an error.
    static member Run(command: Fli.Domain.ExecContext, ?okExitCodes: int list, ?onLine: string -> unit) : Etl<ProcessOutput> =
        Proc.RunLaunch(Launch.ofExec command, okExitCodes, onLine)

    /// Starts a command of a shell and waits for its end: see the other `Run`.
    static member Run(command: Fli.Domain.ShellContext, ?okExitCodes: int list, ?onLine: string -> unit) : Etl<ProcessOutput> =
        Proc.RunLaunch(Launch.ofShell command, okExitCodes, onLine)

    /// A source: the first line that a tool writes when it gets `arguments`, for example `[ "--version" ]`. Put
    /// it in the arguments of a node, and a new version of the tool runs the node again.
    static member Version(program: string, arguments: string list) : Node<string> =
        let launch =
            { Program = program
              Arguments = arguments
              ArgumentText = None
              Folder = None
              Environment = []
              Input = None
              Encoding = None
              Timeout = None
              Text = String.concat " " (program :: arguments) }

        Etl.source "tool-version" (program, arguments) (etl {
            let! token = Etl.cancellationToken
            // Some tools write their version to the error output, or end with an exit code that is not 0.
            let! output = Launch.run launch (fun _ -> true) None token
            let lines = (output.Text + "\n" + output.Error).Split('\n', StringSplitOptions.RemoveEmptyEntries ||| StringSplitOptions.TrimEntries)

            if lines.Length = 0 then
                invalidOp $"The tool wrote no version: {launch.Text}"

            return lines[0]
        })
