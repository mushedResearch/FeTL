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
