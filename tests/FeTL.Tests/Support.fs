module FeTL.Tests.Support

open System
open System.Collections.Concurrent
open System.IO
open System.Text.Json
open System.Text.Json.Serialization
open System.Threading.Tasks
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL

[<assembly: Parallelize(Scope = ExecutionScope.MethodLevel)>]
do ()

let wait (work: Task<'T>) : 'T = work.GetAwaiter().GetResult()

/// Waits for a time, in the code of a test. MSTest runs each test on a thread of the pool, and the engine starts
/// each node on a thread of the pool. The pool adds a thread immediately for a thread that waits for a task. For
/// a thread that sleeps, or that waits for a semaphore, it adds a thread only after some time: with a small pool,
/// such a test keeps the thread that its node needs. Thus the code of a test waits only for tasks.
///
/// The test host keeps one thread of the pool for the full run. With a pool of one thread
/// (`DOTNET_ThreadPool_ForceMinWorkerThreads=1`), the pool thus has no thread for a node, and adds about one
/// thread each second. The tests that MSTest starts get the first of these threads, and a node starts after
/// them: more than 10 seconds after its run, with 24 processors. Thus a test that waits for a start waits for a
/// maximum of 60 seconds.
let pause (milliseconds: int) : unit = Task.Delay(milliseconds).Wait()

let tempFolder () : string = Directory.CreateTempSubdirectory("fetl-").FullName

// The codec of the README. It writes NaN and the infinities as "NaN" and "Infinity".
let private jsonOptions =
    JsonSerializerOptions(NumberHandling = JsonNumberHandling.AllowNamedFloatingPointLiterals)

/// JSON with System.Text.Json.
let json<'T> : Codec<'T> =
    Codec.create
        "json"
        (fun stream (value: 'T) -> JsonSerializer.Serialize(stream, value, jsonOptions))
        (fun stream -> JsonSerializer.Deserialize<'T>(stream, jsonOptions))

/// An example of a codec: an array of numbers as its bytes.
let floats: Codec<float[]> =
    Codec.create
        "f64"
        (fun stream (values: float[]) ->
            let bytes = Array.zeroCreate<byte> (values.Length * 8)
            Buffer.BlockCopy(values, 0, bytes, 0, bytes.Length)
            stream.Write(bytes, 0, bytes.Length))
        (fun stream ->
            use memory = new MemoryStream()
            stream.CopyTo memory
            let bytes = memory.ToArray()
            let values = Array.zeroCreate<float> (bytes.Length / 8)
            Buffer.BlockCopy(bytes, 0, values, 0, bytes.Length)
            values)

/// Counts how many times the code of each node ran.
type Counter() =
    let counts = ConcurrentDictionary<string, int>()
    member _.Ran(name: string) = counts.AddOrUpdate(name, 1, (fun _ count -> count + 1)) |> ignore

    member _.Item
        with get (name: string) =
            match counts.TryGetValue name with
            | true, count -> count
            | _ -> 0

let actions (steps: Step list) : (string * Action) list =
    steps |> List.map (fun step -> step.Node.Name, step.Action)

/// The failure of a run, with no wrapper of the task.
let failureOf (work: unit -> Task<'T>) : exn =
    try
        wait (work ()) |> ignore
        Assert.Fail "The run did not fail."
        null
    with
    | :? AssertFailedException -> reraise ()
    | cause -> cause
