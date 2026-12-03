# FeTL

FeTL is a small F# library for ETL pipelines that are idempotent: a second run with the same inputs does no work.

```text
dotnet add package FeTL
```

FeTL does these tasks:

- It makes a hash from the parameters of each step and from the steps before it.
- It makes the file names from that hash.
- It saves and loads the outputs through plug-ins.
- It keeps with each output what the build read, and it builds an output again only when a read is different.
- It starts processes and sends HTTP requests for the steps that need them.

FeTL does not do these tasks. A plug-in does them:

- The file formats and the data types (a `Codec`).
- The places that keep the data: a folder, an S3 bucket, a DuckDB database (an `IStore` or a `Sink`).
- The transformations (the code of each node).

## Example

```fsharp
open System.IO
open System.Text.Json
open System.Text.Json.Serialization
open FeTL

// FeTL has no file format. A codec is an extension and two functions: see "A codec".
let private options = JsonSerializerOptions(NumberHandling = JsonNumberHandling.AllowNamedFloatingPointLiterals)

let json<'T> : Codec<'T> =
    Codec.create
        "json"
        (fun stream (value: 'T) -> JsonSerializer.Serialize(stream, value, options))
        (fun stream -> JsonSerializer.Deserialize<'T>(stream, options))

let store = LocalStore "data"

// A parameter of the run, and a file that the pipeline does not make.
let factor = Etl.param<float> "factor"
let input = Source.file "in/prices.txt"

// A node: a name, its arguments, a sink and code.
let prices =
    Etl.node "prices" input (Sink.file store json) (etl {
        let! file = input
        return File.ReadAllLines file.Path |> Array.map float
    })

let smoothed (window: int) =
    Etl.node "smoothed" (prices, factor, window) (Sink.file store json) (etl {
        let! values = prices
        let! k = factor
        return values |> Array.windowed window |> Array.map (fun part -> k * Array.average part)
    })

let engine = Engine(log = store)
engine.Set(factor, 2.0)
let result = engine.Run(smoothed 3).Result
```

The first run builds two outputs. The second run reads their stamps and runs no code. A run with `factor` = 10
uses the output of `prices` and writes the output of `smoothed` again, in the same file:

```text
data/prices/be60e916f0b9a997.json            the output: the name of the node and its id
data/prices/be60e916f0b9a997.json.stamp      the stamp: the hash of the content, and what the build read
data/smoothed/3-bf80ca1c55690241.json        the label `3` is the argument `window`
data/smoothed/3-bf80ca1c55690241.json.stamp
data/_fetl/smoothed/3-bf80ca1c55690241.json  the log of the last build: the arguments, the inputs and why it built
```

`engine.Plan node` gives the steps of a run and builds nothing. A node is `Unknown` in a plan when it builds
only if a node before it changes its content. `Graph.mermaid` gives the graph:

```mermaid
flowchart LR
    n0(["file<br/>home-me-in-prices.txt<br/>(probe)"])
    n1["prices<br/>(build)"]
    n2(["factor<br/>(probe)"])
    n3["smoothed<br/>3<br/>(build)"]
    n0 --> n1
    n1 --> n3
    n2 --> n3
```

## The rules

A node has a name, arguments and code. An output has two hashes, and they have different functions.

1. **The arguments say what the node is.** They are the parameters, and the nodes that the node is always made
   from. A node in the arguments is a dependency: FeTL finds it there, with no second list.
2. **The id** of a node is the hash of its name and its arguments. A node in the arguments gives
   its id. The id says what the node is, and it gives the name of the output. It is known with no run, and new
   data in a source does not change it.
3. **The content hash** of an output is the hash of its data. The sink makes it when it saves the output, and
   keeps it in a stamp with the output. The content hash of a source is the hash of its value.
4. **A read is a `let!` on a node.** The code can read each node: a node in its arguments, a different node, and
   a node that the code makes while it runs. The nodes in the arguments are the first reads. The engine makes them
   current before the code, also when the code does not get their value.
5. **The trace** of a build is its reads in their sequence, each with the content hash that the read got. The
   sink keeps the trace in the stamp.
6. **A stored node builds in two conditions.** The sink has no output for its id, or a read of the trace gets a
   different content in this run.
7. **An output that did not change stops the work.** If a node builds again and gives the same content, the nodes
   that read it do not build.

A change of the id gives a new output with a new name, and the old output stays. A change of the content of a
read writes the output again in the same place. Thus:

- A value in the arguments, for example `window`, gives one file for each value.
- A source or a parameter of the run (`Etl.param`) gives one file, which a run with new data writes again.

There are three types of nodes:

| Function | Sink | When the code runs | Use |
| --- | --- | --- | --- |
| `Etl.node`, `Etl.file`, `Etl.files` | Yes | Rule 6 | The steps that do work |
| `Etl.calc`, `Etl.forEach` | No | One time in each run that reads the node | Small work between two steps |
| `Etl.source`, `Etl.param`, `Source.file`, `Source.folder` | No | One time in each run that reads the node | Data that the pipeline does not make |

A source gives a small value that changes when the data changes: a path with a size and a time, the ETag of an
S3 object, the largest date in a table. A source can read only sources.

- `Source.file` is a file, identified by its size and its time. `Source.fileContent` is a file, identified by its
  content: the engine reads the file in each run.
- `Source.folder (path, "*.csv")` is a large folder, identified by the number of its files, the sum of their sizes,
  the time of the newest change, and a digest of each file's relative path, size and modification time. The engine
  reads file metadata only, not file contents.

Two node objects with one id are one node for the run: the engine runs its code one time. Thus a function can
make a node again each time that it is called. `()` is the arguments of a node with no arguments, for example
`Etl.source "now" () (etl { ... })`.

A node with no sink has no content hash of its own. Its content changes when the content of a node that it read
changes.

A run reads the stamp of each stored node that it comes to. The engine keeps no other state: the stamps are in
the sinks, with the outputs.

When the trace has only the nodes in the arguments, the engine compares the content hashes and starts no code.
The nodes of the example are such nodes. For a node that read more, see "Nodes that the code makes".

### A change of the code

FeTL does not find a change of the code. When a change of the code changes the output, give the node a new name:

```fsharp
let pricesV2 =
    Etl.node "prices-v2" input (Sink.file store json) (etl {
        let! file = input
        return File.ReadAllLines file.Path |> Array.map float |> Array.filter (fun price -> price > 0.0)
    })
```

The node then has a new id and a new output, and the old output stays. For the code of a script, put the script
in the arguments of a node. Each change of the script then builds the node again:

```fsharp
let script = Source.fileContent (__SOURCE_DIRECTORY__ + "/" + __SOURCE_FILE__)

let report =
    Etl.node "report" (prices, script) (Sink.file store json) (etl {
        let! values = prices
        return Array.max values
    })
```

### A forced build

`Engine.Force` builds a node in a run, also when its stamp is current:

```fsharp
let forced = Engine()
forced.Force prices            // the code of `prices` runs, also with a current stamp
forced.Run(prices).Wait()
```

- Rule 7 applies: if the forced build gives the same content, the nodes that read it do not build.
- A plan shows the node as `Build`.
- `Force` on a node with no sink is an error. `Force` after the run read the node is an error.

### Hashes

`Hash.ofValue` gives the same hash in each process. It accepts numbers, text, dates, enumerations, tuples,
records, unions, nodes, and deterministic ordered collections (`list`, arrays including multi-dimensional primitive
arrays, `ResizeArray`, `Map`, `Set`, `SortedDictionary`, `SortedSet`, `SortedList`, `ImmutableList`,
`ImmutableArray`, `ImmutableSortedSet`, `ImmutableSortedDictionary`, and `IHashable` values). Unordered
collections (`Dictionary`, `HashSet`, `ImmutableDictionary`, `FrozenDictionary`, `Hashtable`, `ConcurrentBag`),
functions, opaque objects, and cyclic graphs are errors. `Hash.canonical` gives the text that the hash is made
from.

### File names

A sink gets a `Slot` (the name, a label and the id). `Slot.Path "parquet"` is `name/label-id16.parquet`, and
`Slot.Ident` is `name_id16` (prefixed with `_` when the name starts with a digit), for a table. The label is the
text of the arguments that are not nodes. The name can contain `/` (no leading/trailing `/`, no `.`/`..` segments,
and not starting with the reserved `_fetl` prefix). `node.Slot` gives the slot with no run.

## Nodes that the code makes

A node is a call that the engine remembers. The name and the arguments are the key of the call, and the output
is its result. Thus code can make a node while it runs, and read it. A graph of all the nodes does not have to
exist before the run.

```fsharp
type Entry = { Weight: int; Below: string[] }

// `loadEntry` reads an entry from a table or from a file.
let entry (name: string) : Node<Entry> = Etl.source "entry" name (etl { return loadEntry name })

// The weight of an entry and of each entry below it.
let rec weight (name: string) : Node<int> =
    Etl.node "weight" name (Sink.file store json) (etl {
        let! found = entry name
        let! weights = Array.map weight found.Below      // one node for each entry below, at the same time
        return found.Weight + Array.sum weights
    })

let total = Engine().Run(weight "root").Result
```

- No node is in the arguments of `weight`. Its code reads the source `entry name`, and then the node of each
  entry below.
- The first run builds one output for each entry. The stamp of each output has the trace of its build.
- A second run with the same entries builds nothing.
- A new weight of one entry builds the node of that entry and the nodes from it to the root. The other nodes do
  not build.

The engine makes the nodes in the arguments current. It then checks the output of a stored node:

```mermaid
flowchart TD
    A["the nodes in the arguments<br/>are current"] --> B{"does the sink have<br/>a complete stamp?"}
    B -- no --> BUILD["build: run the code, and<br/>save the output with the trace"]
    B -- yes --> C{"do the nodes in the arguments<br/>have the content of the trace?"}
    C -- no --> BUILD
    C -- yes --> D{"did the last build<br/>read more?"}
    D -- no --> REUSE["reuse: no code runs"]
    D -- yes --> E["run the code again, and<br/>compare each read with the trace"]
    E -- "a read is different" --> CONTINUE["the code continues: build"]
    E -- "the last read of the trace<br/>is the same" --> STOP["stop the code: reuse"]
```

When the last build read more than the nodes in the arguments, the engine runs the code again. It compares each
read with the trace:

- **A read is different**: a different node, or a different content. The code continues to its end, and the
  engine saves the new output with the new trace.
- **The last read of the trace is the same.** The output is current. The engine stops the code at that `let!`,
  and does not load the value of that read.

The rules for the code of a stored node that reads more than its arguments:

- The code before the last read runs in each run that reads the node. Keep it small, and put the work after the
  last read.
- The code before the last read must use only the arguments and the values that it read. If it uses a clock or
  a file that is not a source, its reads can be different from the trace. The node then builds.
- The run loads the value of each read before the last read.
- The stop of the engine uses an internal cutoff signal at the `let!`: `finally` and `use` blocks run, while
  `try ... with` handlers are bypassed so user `OperationCanceledException` or catch-all blocks never confuse a
  cache hit with cancellation.
- A caught failure of a dynamic read is recorded in the trace (by exception type and message), so the node
  reuses while the failure is unchanged and rebuilds if the failure changes or the dependency recovers.
- Code that writes its output before its last read builds in each run. `Etl.file` and `Etl.files` tell the
  engine at the first write. `Etl.slot` is a write for the engine: ask for the slot after the last read.
- The answer of a handler of `Engine.HandleRead` is a read: see "Plug points".

An `Etl.calc` node and a source have no stamp. Their code runs to its end, one time in each run that reads them.
The content hash of an `Etl.calc` node is made from its id and the content hashes of its reads.

### A list that is known only at run time

`Etl.forEach` makes one node for each item of a list:

```fsharp
type Candidate = { Price: float; Volume: float }

let candidates = Etl.param<(string * Candidate[])[]> "candidates"   // one item for each symbol
let score (symbol: string) (found: Candidate[]) = symbol, found |> Array.sumBy (fun c -> c.Price * c.Volume)

let perSymbol =
    Etl.forEach "per-symbol" candidates (fun (symbol, found) ->
        Etl.node "symbol" (symbol, found) (Sink.file store json) (etl { return score symbol found }))

let fanIn = Engine()
fanIn.Set(candidates, [| "AAPL", [| { Price = 1.0; Volume = 2.0 } |] |])
fanIn.Ensure(perSymbol).Wait()        // builds only the symbols whose candidates are new
```

- The item is in the arguments of the node that the function gives. A change in the candidates of one symbol
  thus builds only the node of that symbol. A "splitter" node for each symbol is not necessary.
- The value of `perSymbol` is the values of those nodes, in the sequence of the items.
- `Etl.forEach` is an `Etl.calc` node with this code: read the list, make the node of each item, and read those
  nodes at the same time.
- When an item changes, its node gets a new id. The old output stays in the store.

Code that selects one node is the same construct:

```fsharp
let largest =
    Etl.calc "largest" candidates (etl {
        let! all = candidates
        let symbol, found = all |> Array.maxBy (fun (_, found) -> found.Length)
        return! Etl.node "symbol" (symbol, found) (Sink.file store json) (etl { return score symbol found })
    })
```

### Recursion and cycles

- The engine runs nodes as native .NET tasks and yields when the execution stack runs low: see "How the code of a
  node runs". The tests run a recursion of 30,000 nodes, and a chain of 30,000 nodes in the arguments.
- A run comes to each node that the root reads, and reads its stamp. A run of a large tree thus reads many
  stamps, also when it builds nothing.
- A cycle of nodes is an error, and FeTL does not find a fixed point. The failure names the nodes:
  `The node 'b' needs the node 'a', and 'a' needs 'b'. The run would not end.`

### A plan and the graph

- `Engine.Plan` writes nothing. It runs the sources, `Etl.calc` nodes, and tracked `Engine.HandleRead` effects,
  and replays stored nodes whose last build read more than their arguments.
- A plan stops a non-source node with `Unknown` before executing external tasks, `Etl.scratch`, `Etl.workspace`,
  or untracked `Engine.Handle` effects, and stops at the first read that is different or whose content is unknown.
  The plan loads only the values read before that point.
- A plan has only the nodes that it came to. The nodes that the code reads after such a read are not in the plan.
- `Step.Reads` is the nodes that the code of a step read outside its arguments. `Graph.mermaid` shows each of
  them with a dotted arrow. `Graph.nodes` has only the nodes in the arguments.

## The change of an input

`Etl.changes differ node` reads a node. It gives the change of that node since the last build of the node that
runs:

| Result | When |
| --- | --- |
| `Same` | The content hash is the hash that the last build got. The engine loads no value |
| `Delta d` | The hash is different, and the sink of the node has the version that the last build read. `d` is the result of `differ` for that version and the value now |
| `Whole value` | Each other case: the node that runs has no complete output, its build is forced, or the sink does not have that version |

The default is a hash against a hash. `Diff.none` gives `Same` or `Whole`, which is correct for a file. A value
that is a collection can have a difference:

| Function | Values | The difference |
| --- | --- | --- |
| `Diff.none` | Each value, for example a `Blob` | None: the result is `Same` or `Whole` |
| `Diff.set` | `Set<'T>` | `SetDelta<'T>`: `Added` and `Removed` |
| `Diff.items` | `'T[]`, as a set | `SetDelta<'T>` |
| `Diff.byKey key` | `'T[]` of items that have a key, for example the rows of a table | `ItemsDelta<'T>`: `New`, `Changed` (the old item and the new item) and `Gone` |
| `Diff.files` | `FileSet` | `ItemsDelta<FileEntry>`, from the two manifests |

A differ is a function that gets the old value and the new value. For a different type, write a function with
those parameters.

```fsharp
let names = Etl.param<string[]> "names"
// This sink keeps the version before the current one.
let listing = Etl.node "listing" names (Sink.fileWithPrevious store json) (etl { return! names })

// An index that is made from the last index and from the names that are new or gone.
let index =
    Etl.node "index" listing (Sink.file store json) (etl {
        let! last = Etl.previous<string[]>
        let! change = Etl.changes Diff.items listing

        match last, change with
        | Some index, Same -> return index
        | Some index, Delta delta ->
            return
                index
                |> Array.filter (fun name -> not (delta.Removed.Contains(name.ToLowerInvariant())))
                |> Array.append [| for name in delta.Added -> name.ToUpperInvariant() |]
                |> Array.sort
        | _, Whole all -> return all |> Array.map (fun name -> name.ToUpperInvariant()) |> Array.sort
        | None, _ -> return failwith "With no last output, the change is all of the value."
    })
```

- `Etl.changes` is a read, as a `let!` on the node is. Rule 6 says if the node builds, and the change says how
  much work the build does.
- `Etl.previous` gives the last output of the node that runs, or nothing when the sink has no complete output.
  Ask for it before the code changes the output.
- A sink keeps the version before the current one only when it is made for that. `Sink.fileWithPrevious` keeps a
  second file, `name/label-id16.previous.ext`. `Etl.files` keeps a second manifest (`files.previous.json`); a
  previous `FileSet` holds manifest metadata only (`.Files` and `Diff.files` work, while `.Blob`/`.Blobs` raise
  `InvalidOperationException`). Both rotate the previous version only when content actually changes, never on
  no-op or failed builds. `Sink.file` and `Etl.file` keep only the current version.
- A sink keeps one older version. If the input changed two times between two builds of the node that reads it,
  the result is `Whole`.
- After a build that stopped, the node has no complete output. `Etl.previous` then gives nothing, and each change
  is `Whole`. Thus the code must make a correct output from `Whole`.

## Plug points

| Plug point | Type | In the library | What you add |
| --- | --- | --- | --- |
| A place for files | `IStore` (8 members, cancellation-aware) | `LocalStore` | S3: `Uri` gives `s3://bucket/key`, `Write` and `Import` are an upload |
| A file format | `Codec<'T>` | none: see "A codec" | JSON, Parquet, Arrow, CSV, arrays of numbers |
| A place for outputs | `Sink<'T>` (`Stamp`, `Save`, `Load`, `Previous`, cancellation-aware) | `Sink.file`, `Sink.fileWithPrevious` | A table in DuckDB or in a database |
| External data | `Etl.source` | `Source.file`, `Source.fileContent`, `Source.folder` | An S3 object, a prefix, a table |
| A service | `IEffect<'R>`, `Engine.Handle`, `Etl.perform` | none | A connection to a database, an S3 client |
| External data that a service reads | `IEffect<'R>`, `Engine.HandleRead`, `Etl.perform` | none | A row of a table, the list of the objects below a prefix |

For a tool that reads and writes files by address, such as DuckDB, use `Etl.file`. The code gets a `Blob` and
writes it with `Blob.WriteFile`. The store gives the address to write to, and the file gets its final name only
after the code ended with no failure. The value of the node is the `Blob`, and the next node reads `Blob.Uri`.

A sink decides what "the same content" is. `Sink.file` and `Etl.file` use the hash that the store gives when it
writes the file: `IStore.Write` and `IStore.WriteAt` give the content hash of what they wrote. FeTL does not read
an output again for its hash. `LocalStore` gives the SHA-256 of the bytes:

- For a codec, the hash is made while the codec writes. A codec that writes a part of the file a second time
  gets the hash of the complete file, with one more read.
- For a tool that writes to an address, `LocalStore` reads the file one time before the file gets its final name.

The table sink of the DuckDB example uses a hash of the rows that does not change with their sequence. A sink
that cannot make such a hash gives a new hash for each build: the nodes that read it then build after each build.

A sink keeps the stamp of an output: the trace of the build and the content hash.

- `Save` gets the trace. The sink must keep all of it, and `Stamp` must give it back.
- `Stamp.format` gives a stamp as text, and `Stamp.parse` reads that text: for a sink that keeps its stamps in a
  table.
- The text has the hash of the content hashes of the nodes in the arguments, then the content hash. Each line
  after them is one read: its key and its content hash.
- A stamp of version 0.1.0 has only the first two lines. It stays current.
- `Previous` gives the version before the current one, for `Etl.changes`. A sink that keeps one version uses
  `Sink.noPrevious`.

A plug-in effect implements `IEffect<'R>` so the compiler checks its return type at both `Etl.perform` and
`Engine.Handle` / `Engine.HandleRead` (handlers match concrete types, base classes, and interfaces). A handler of
`Engine.HandleRead` records its answer as a traced read of the node:

```fsharp
type Rate =
    | Rate of currency: string
    interface IEffect<float>

let price =
    Etl.node "price" 100.0 (Sink.file store json) (etl {
        let! rate = Etl.perform (Rate "EUR")
        return 100.0 * rate                                // the work, after the last read
    })

let engine = Engine()
engine.HandleRead(fun (Rate currency) -> task { return rates[currency] })
```

- The trace has the hash of the effect and the hash of the answer. The effect and the answer must be values that
  `Hash.ofValue` accepts.
- The engine asks the handler in each run that reads the node, also in a plan. The node builds when the answer
  is different.
- The engine does not know what a handler of `Engine.Handle` reads. Use that member for a service, for example a
  connection.

[tests/FeTL.Tests/DuckDbTests.fs](tests/FeTL.Tests/DuckDbTests.fs) is an example with DuckDB: a CSV source, a
Parquet file that DuckDB writes, a table sink with its stamps in a table, and a handler. [tests/FeTL.Tests/PlugTests.fs](tests/FeTL.Tests/PlugTests.fs)
has a store that is not a folder. The library has no S3 package and no DuckDB package.

### A codec

A codec is an extension and two functions. The codec `json` of the example writes JSON with System.Text.Json:

- Its options write `NaN` and the infinities as `"NaN"` and `"Infinity"`. With the default options,
  `JsonSerializer` fails for `NaN`.
- Version 0.1.0 had `Codec.json`, with the default options. For a value with no `NaN`, the codec of the example
  writes the same bytes, thus the same content hashes. A copy of it with the default options gives the bytes of
  `Codec.json` for each value.
- `Codec.create` makes a codec from two functions that do not wait. For a codec that waits, make the record
  `Codec<'T>` (`Ext`, `Write`, `Read`) yourself.

## A node that reads what the pipeline does not make

Two parts of a stamp control a node. The trace says if **the node** builds. The content hash says if **the nodes
that read it** build. FeTL does not see what a process or a request reads, and it does not know if the same
inputs give the same bytes. Thus the author selects one of four forms:

| Form | The step | How to make the node | When it runs |
| --- | --- | --- | --- |
| 1 | Makes its output from its inputs only: it converts, compresses, renders, compiles | The inputs and the parameters are in the arguments, with `Proc.Version` for a tool | When an input, a parameter or the version of the tool changes |
| 2 | Reads data from outside, and a small question finds a change | A source for that data is in the arguments: `Source.file`, `Http.head`, a query | When the value of the source changes |
| 3 | Reads data from outside, and only the step can find a change: a mirror, a scraper, an export | A source of time is in the arguments: `Source.eachRun` or `Source.every period` | In each run, or one time in each period |
| 4 | Changes a thing that is not its output: it loads a table, it sends a message | The output is a small record of what the step did. The effect must be safe to do again | As form 1 or 2, and again after a failure |

In form 3 the node runs in each run, and its content hash controls the nodes after it: with the same output, they
do not run. For each form:

- A current output starts no work: the code does not start, or the engine stops it at its last read. The output
  is complete, or it is not there.
- A step can run more than one time for the same inputs: after a failure, after a cancellation, after the loss
  of a stamp, and for two runs at the same time. A second run must be safe.
- A step that gives different bytes for the same inputs is correct, and the nodes after it run after each of its
  runs.

## A set of files

`Etl.files` is a node whose output is many files, for example the files of a process. The code gets a writer.
Its tools write to `out.Scratch`, and the code then registers each file of the output:

```fsharp
let frames (scene: Node<Blob>) =
    Etl.files "frames" (scene, Proc.Version("blender", [ "--version" ])) store (fun out ->
        etl {
            let! input = scene
            let! _ = Proc.Run("blender", arguments = [ "-b"; input.Uri; "-o"; out.Scratch + "/frame_####" ])
            do! out.RegisterFolder(out.Scratch, "*.png")
        })
```

```text
frames/a1b2c3d4e5f60718/frame_0001.png          a file of the set
frames/a1b2c3d4e5f60718.files.json              the manifest: path, length and SHA-256 of each file
frames/a1b2c3d4e5f60718.files.json.stamp        the stamp of the node
```

- The value of the node is a `FileSet`: `set.Files`, `set.Blob path` and `set.Blobs`. Give a tool the files of the
  set, not the folder: a file of an older build that is not in the manifest stays in the store.
- The content hash of the node is the hash of the manifest. The nodes after it run again only when a file is new,
  different or gone.
- `Register` reads each file one time for its hash; `Write` hashes the stream on the fly without re-reading. A file
  that is in the last manifest with the same hash does not go to the store again.
- A file goes to the store with `IStore.Import`. `LocalStore` moves a file of the scratch folder, with no second
  write, and it copies a file of a different folder.

A node has two folders of this computer:

| Folder | In the code | Use |
| --- | --- | --- |
| The scratch folder | `out.Scratch`, `Etl.scratch` | New and empty in each run. The engine removes it after the code |
| The workspace | `out.Workspace`, `Etl.workspace` | It stays between the runs: for a tool of form 3 that updates a folder |

`Engine(workFolder = "...")` gives the folder for the two. Put it on the disk of the store: a move is then a change
of the name. With no such folder, a scratch folder is in the temporary folder of the system, and a node cannot
have a workspace. FeTL does not trust a workspace: each run makes the hash of each file that the code registers.

## A process

`Proc.Run` and `Proc.Shell` start a process and return its exit code, standard output, and standard error
(`ProcessOutput`), either from direct named arguments or from a reusable `ProcessSpec` (`Proc.Spec`,
`Proc.ShellSpec`):

```fsharp
let commit =
    Etl.node "commit" repository (Sink.file store json) (etl {
        let! folder = repository
        let! result = Proc.Run("git", arguments = [ "rev-parse"; "HEAD" ], workingDirectory = folder.Path)
        return result.Text
    })
```

- Standard output and standard error are drained concurrently by independent readers while the process runs.
- A cancellation of the run stops the process tree (and a pre-cancelled token never starts the process). `timeout`
  kills the process tree after its duration and raises `TimeoutException`.
- An exit code that is not in `okExitCodes` (`[ 0 ]` by default) raises `ProcessFailedException`, with the command
  and the last lines of standard error.
- When `workingDirectory` is omitted, the process runs in the node's scratch folder.
- `onLine` receives each line of output/error as the process runs.
- `Proc.Shell(command, ?shell, ...)` runs a command under a `Shell` (`Sh`, `Bash`, `Zsh`, `Cmd`, `PowerShell`,
  `Pwsh`, `Wsl`, or `Custom(program, flag)`).
- `Proc.Version(program, arguments)` is a source: the first non-empty line that the tool writes for its version.

## HTTP

In the code of a node, FsHttp works with no help: `let!` gets the result of `Request.sendAsync` or
`Request.sendTAsync`, and the request stops with the run. `Http` has the nodes that each pipeline writes:

```fsharp
let prices =
    let head = Http.head "prices-head" url (fun url -> http { HEAD url; AuthorizationBearer token })
    Http.download "prices" head store "csv" (fun url -> http { GET url; AuthorizationBearer token })
```

- `Http.head` is a source: one HEAD request, with the ETag, the time of the last change and the length (form 2).
- `Http.download` keeps the body of a GET request in a store, as a stream. It runs when the source changes.
- `Http.fetch` is the download for a server that gives no ETag, no time and no length (form 3). Its trigger is a
  source of time. With the same body, the nodes after it do not run.
- The function makes the request, thus a secret is in no argument, no hash and no log.
- A status that is not 2xx is an `HttpFailedException`. Transient errors are checked before clearing an existing
  stamp, so a failed retry never clobbers a prior valid output.

An `HttpPolicy` has the retries and the limit. `Http` uses `HttpPolicy.Default`: 3 retries, a first delay of
1 second, and 8 requests at the same time. Use one policy for one server.

- A retry is for a failure that can go away: no connection, a connection that stops, a timeout, and the statuses
  408, 429, 500, 502, 503 and 504. A different status, for example 404, gets no retry.
- The delay becomes two times as long after each retry. If the server gives `Retry-After`, the delay is that time.
- A download that stops in the body starts again from its start.
- Only requests whose HTTP method is safe to retry (`GET`, `HEAD`, `PUT`, `DELETE`, `OPTIONS`) are retried; `POST`
  gets no retry. `policy.Send request` gives code the same retries and concurrency limit.
- A cancellation of the run stops a request and a delay.

## How the code of a node runs

`etl { }` builds a lightweight `Etl<'T>` (`IRunContext -> Task<'T>`) compiled directly over F#'s native `task { }`
state machines with synchronous fast paths for cache hits and immediate effects:

| Construct | What it gets |
| --- | --- |
| `let!` on a node, or on an array of nodes | The value of the node, or an array of the values. The nodes of an array run at the same time |
| `let!` on `Etl.changes differ node` | The change of the value of the node: see "The change of an input" |
| `let!` on a `Task<'T>`, a `Task`, a `ValueTask<'T>`, a `ValueTask`, or any awaitable | The result of the task |
| `let!` on an `Async<'T>` | The result. The computation starts with the cancellation token of the run |
| `let!` on other `Etl<'T>` code | The result of that code |
| `for` on an `IAsyncEnumerable<'T>` | Each item. The enumerator gets the cancellation token of the run |
| `let! token = Etl.cancellationToken` | The cancellation token of the run |

Each node body runs against an engine-supplied execution context:

- The engine sees each node and tracked `Engine.HandleRead` effect that the code reads, and records it in the trace.
- When replaying a stored node whose recorded reads all match, the engine stops the body with an internal cutoff
  signal that runs `finally`/`use` cleanup without triggering `try ... with` handlers.
- A failure of a read, task, or handler is raised at the `let!`, where `try ... with` can catch it.
- Typed plug-in effects (`IEffect<'R>`) let tests and applications swap services via `Engine.Handle` /
  `Engine.HandleRead`.
- Code that awaits tasks or other nodes holds no thread while waiting.
- Deep node graphs (30,000+ levels) stay off the call stack via `RuntimeHelpers.TryEnsureSufficientExecutionStack()`
  + `Task.Yield()` guards, adding zero overhead on shallow graphs.

The nodes in the arguments of a node run concurrently, as do arrays of nodes read with a single `let!`.
`Engine(maxParallel = n)` limits how many nodes execute CPU work at the same time; nodes waiting on child nodes or
async tasks release their slot until resumed.

A `Limit` is a second limit for the nodes that share it, for example the nodes that open a large store:

```fsharp
let heavy = Limit 2                                   // at most 2 of these nodes at the same time

let bars (symbol: string) =
    Etl.node "bars" symbol (Sink.file store json) (etl { return [| 1.0; 2.0 |] (* opens a large store *) })
    |> Etl.limit heavy

let wide = Engine(maxParallel = 16)                   // the light nodes run 16 wide
```

- A node holds a place of its limit while its code and its sink run, also while its code waits for a task.
- It gives the place back while it waits for the value of a different node. Thus two nodes with one limit cannot
  stop each other.
- The limit is not a part of the id. A node has one limit: a second `Etl.limit` replaces the first.
- The places are for the limit: two engines share them, as for an `HttpPolicy`.

`Step.Seconds` is the time of the code of a node, of the tasks that its code waits for, and of its sink.
`Step.Waited` is the time that the node waited: for a thread, for a place of `maxParallel`, for a place of its
limit, or for the value of a different node. The log of a build has the two times.

### Cancellation

`Engine(cancellationToken = token)` gives a token to the run. Give `Etl.cancellationToken` to each call in the
code that accepts a token, for example to `HttpClient`. After the cancellation:

- The engine starts no code.
- Code that waits gets `OperationCanceledException` at its `let!`, also for a task that has no token. Its
  `finally` and `use` then run.
- The run ends with `OperationCanceledException`, not with `NodeFailedException`.
- A node that stopped has no stamp, and the next run builds it.
- The engine passes the cancellation token to `IStore` and `Sink<'T>` operations, so cancelled writes abort cleanly
  and leave no partial file or stamp.

## The events of a run

`engine.Events` gives the events of the run until now, in their sequence. Read it while the run goes, or after
the run. `string event` is a line for a log:

```fsharp
let engine = Engine(log = store)
engine.Set(factor, 10.0)
engine.Run(smoothed 3).Wait()

for event in engine.Events do
    printfn "%O" event
```

```text
18:11:39.094 start factor
18:11:39.094 start file(home-me-in-prices.txt)
18:11:39.095 probe factor: ran 0.000 s
18:11:39.095 probe file(home-me-in-prices.txt): ran 0.000 s
18:11:39.097 reuse prices: the code did not start
18:11:39.098 start smoothed(3)
18:11:39.102 build smoothed(3): ran 0.000 s, waited 0.003 s, because the content of 'factor' is different
```

`engine.OnEvent` attaches a handler that gets each event at the time of the event, for example a logger:

```fsharp
let engine = Engine(log = store)
engine.OnEvent(fun event -> printfn "%O" event)     // or: logger.LogInformation(event.Text)
engine.Set(factor, 10.0)
engine.Run(smoothed 3).Wait()
```

- Attach a handler before the run: it does not get the events that occurred before. An engine can have more than
  one handler.
- The engine calls the handlers for one event at a time, in the sequence of `engine.Events`. Thus a handler
  needs no lock.
- A handler runs on the thread that makes the event, and a node waits while it runs. A handler must be fast.
- The engine ignores the failure of a handler: a logger cannot stop a run.

An event has a time in UTC (`Time`), a node (`Node`) and a kind (`Kind`):

| Kind | When | The line |
| --- | --- | --- |
| `Started` | The engine starts the code of the node | `start` and the node |
| `Ended step` | The node ended with no failure | The action, the node, what the code did, the times, and why the node builds |
| `Failed cause` | The code or the sink failed, or a cancellation stopped the node | `fail`, the node and the message. For a cancellation: `cancel` and the node |

- `Step.Ran` says what the code did. `NotStarted`: the code did not start. `Stopped`: the engine stopped the code
  at a read. `ToEnd`: the code ran to its end.
- A node with the action `Reuse` has no `Started` event when its trace has only the nodes in its arguments. If
  the code read more in its last build, the events are `Started` and then `Ended`, with `Stopped` in the step.
- `Step.Why` says why a node builds: the sink has no complete output, the node is forced, or the content of a
  read is different. The log of a build has the same text.
- A node that failed has a `Failed` event and no step. Each node that reads it has a `Failed` event with the
  same failure.
- `event.Text` is the line with no time.
- A plan adds events only for the sources, which it runs. The steps of a plan have `Ran` and `Why`: a node that
  is `Unknown` says which content the plan does not know.

## Public types

The arguments of `Engine`:

| Argument | If not given | What it does |
| --- | --- | --- |
| `maxParallel` | The number of processors | The largest number of nodes whose code runs at the same time |
| `log` | No log | A store for the log of each build, under `_fetl/` |
| `cancellationToken` | No cancellation | Stops the run: see "Cancellation" |
| `workFolder` | The temporary folder, and no workspace | The folder for the scratch folders and the workspaces |

The members of `Engine`:

| Member | What it does |
| --- | --- |
| `Set(parameter, value)` | Gives the value of a parameter, before the run reads it |
| `Handle<'E, 'R when 'E :> IEffect<'R>>(handler)` | Answers typed effects of type `'E` (including subclasses and interfaces) performed via `Etl.perform` |
| `HandleRead<'E, 'R when 'E :> IEffect<'R>>(handler)` | The same, and records the answer as a traced read of the node |
| `Force node` | Builds a node with a sink, also when its stamp is current |
| `Run node` | Gives the value of a node |
| `Ensure node` | Makes the output of a node current, and does not load its value |
| `Plan node` | Gives the steps of a run, and builds nothing |
| `Steps` | The steps that the run made until now, in the sequence of their end |
| `Events` | The events of the run until now: see "The events of a run" |
| `OnEvent handler` | Attaches a handler that gets each event at the time of the event, for example a logger |

`Step`, a node in a plan or in a run:

| Field | Type | What it is |
| --- | --- | --- |
| `Node` | `Node` | The node |
| `Action` | `Action` | What the run does for the node |
| `Content` | `Hash option` | The content hash of the output. In a plan, a node that builds has none |
| `Seconds` | `float` | The time of the code, of the tasks that it waits for, and of the sink. 0 in a plan |
| `Waited` | `float` | The time of the waits for a thread, for a place, for a limit, or for the value of a different node |
| `Reads` | `Node list` | The nodes that the code read outside its arguments, in the sequence of the reads |
| `Ran` | `Ran` | What the code did: `NotStarted`, `Stopped` or `ToEnd` |
| `Why` | `string` | Why the node builds, or why a plan does not know its action. Empty for each other action |

`Action`:

| Case | What the run does |
| --- | --- |
| `Probe` | Runs the code of a source, to get the hash of its value |
| `Reuse` | The output is current: the code does not run, or the engine stops it at its last read |
| `Build` | Runs the code and keeps the result in the sink |
| `Compute` | Runs the code of a node that has no sink |
| `Unknown` | Only in a plan: the node builds only if the content of a node before it changes |

The other types:

| Type | Fields and members |
| --- | --- |
| `IEffect<'R>` | Marker interface for a typed plug-in effect handled by `Engine.Handle` / `Engine.HandleRead` |
| `Slot` | `Name`, `Label`, `Id`; `Key` (`name/label-id16`), `Path ext` (`name/label-id16.ext`), `Ident` (`name_id16`) |
| `Blob` | `Store`, `Key`, `Uri`, `Exists()`, `OpenRead()`; `Content` after `Write` or `WriteFile` |
| `FileStamp` | `Path`, `Length`, `Modified`: the value of `Source.file` |
| `FileContent` | `Path`, `Content`: the value of `Source.fileContent` |
| `FolderStamp` | `Path`, `Files`, `Length`, `Modified`, `Digest`: the value of `Source.folder` |
| `FileSet` | `Files` (each with `Path`, `Length`, `Content`), `Blob path`, `Blobs`: the value of `Etl.files` |
| `ProcessSpec`, `Shell`, `ProcessOutput` | Process specification, shell choice, and captured exit code/stdout/stderr for `Proc` |
| `Limit` | `Places`: see `Etl.limit` |
| `RunEvent` | `Time`, `Node`, `Kind` (`Started`, `Ended of Step`, `Failed of exn`); `Text` |
| `Change<'T, 'D>` | `Same`, `Delta of 'D`, `Whole of 'T`: the result of `Etl.changes` |
| `SetDelta<'T>` | `Added`, `Removed`: the result of `Diff.set` and `Diff.items` |
| `ItemsDelta<'T>` | `New`, `Changed`, `Gone`: the result of `Diff.byKey` and `Diff.files` |
| `Stamp` | `Trace`, `Content`; `Stamp.format`, `Stamp.parse`, `Stamp.read`, `Stamp.write`, `Stamp.clear`, `Stamp.keep` |
| `Trace` | `Inputs` (the hash of the content hashes of the nodes in the arguments), `Reads` |
| `Read` | `Key` (the id of a node, or the hash of an effect), `Content` |

## What FeTL does not do

- **It does not find a change of the code.** Give the node a new name: see "A change of the code".
- **It does not keep the history of an output.** New data in a source writes the output again in its place.
  `Sink.fileWithPrevious` and `Etl.files` keep one version before the current one.
- **It does not know the nodes that code makes before the code runs.** Each run runs that code to its last read.
- **It does not find a fixed point.** A cycle of nodes is an error.
- **It does not delete the outputs of ids that no node has now.** The logs in `_fetl/` say what an output is.
- **It does not release values.** An engine keeps each value that it loaded until the end of the run.
- **It does not limit the tasks that wait at the same time.** An `HttpPolicy` limits its requests. A different
  task has no limit: a fan-out of 5,000 of them runs 5,000 at the same time.
- **It does not delete a file that left a set of files.** The file stays in the store, and the set does not
  have it.
- **It does not stop the other nodes when a node fails.** The run ends after each node that started came to its end.
- **It does not know what a handler of `Engine.Handle` reads.** Put all that changes the output in the arguments,
  or use `Engine.HandleRead`.
- **It does not see two different nodes with one id.** A name must identify the code and the type of a node.
- **It does not stop two runs that write one output at the same time.** Each file is complete, but the stamp can
  be the stamp of the other run. The next run then builds the node again.
- **It does not skip a node whose code gives different bytes for the same inputs.** The result is correct, and
  the nodes after it run.

## Changes in version 0.3.0

| Version 0.2.0 | Version 0.3.0 |
| --- | --- |
| Untyped user effects (`Etl.perform (e: 'E) : Etl<'R>`) | User effects implement `IEffect<'R>` so `Etl.perform`, `Engine.Handle`, and `Engine.HandleRead` type-check return types at compile time |
| `IStore` had 6 methods without `CancellationToken` | `IStore` takes a `CancellationToken` on every async method and adds `TryOpenRead` and `Delete` |
| `Sink<'T>` methods took no `CancellationToken` | `Sink.Stamp`, `Save`, `Load`, and `Previous` take a `CancellationToken` |
| `Proc` wrapped the `Fli` package (`Launch.ofExec`/`ofShell`) | `Fli` dependency removed; native `ProcessSpec`, `Shell`, `Proc.Spec`, `Proc.ShellSpec`, `Proc.Run`, and `Proc.Shell` |
| `FolderStamp` tracked count, bytes, and latest timestamp | `FolderStamp` also includes `Digest` so renames and same-size replacements invalidate downstream nodes |
| `FileSet` from `Etl.previous` allowed `.Blob`/`.Blobs` calls | `FileSet` from `Etl.previous` rejects `.Blob`/`.Blobs` with `InvalidOperationException` (`Files` and `Diff.files` remain supported) |

Version 0.3.0 also replaces the vendored `EffectfulCode.fs` and self-hosted engine strands with a task-based `Etl<'T>` runner and native `task { }` engine, fixes idempotency/concurrency/cancellation edge cases across `Engine`, `Store`, `Node`, `Hash`, `Process`, and `Http`, and preserves v0.1.0/v0.2.0 node IDs.

## Changes in version 0.2.0

| Version 0.1.0 | Version 0.2.0 |
| --- | --- |
| `node \|> Etl.version 2` | A new name: `Etl.node "prices-v2" ...`. A node of version 1 keeps its id and its output |
| `Codec.json` | The codec `json` of the example: see "A codec" |
| `Step.Seconds` had the waits for a place | `Step.Seconds` is the time of the code. `Step.Waited` is the time of the waits |
| The log of a build has `version` | The log has `waited`, and no `version` |

| The code got a value only from a node in its arguments | The code can read each node, and the stamp keeps the reads: see "Nodes that the code makes" |
| `Sink<'T>` had `Stamp`, `Save` and `Load` | A sink also has `Previous`: use `Sink.noPrevious` for a sink that keeps one version |
| `Sink.Save` got the hash of the inputs | `Sink.Save` gets a `Trace` |
| `Stamp` had `Inputs` and `Content` | `Stamp` has `Trace` and `Content`. A stamp file of version 0.1.0 stays current |

Version 0.2.0 has these new parts: `Etl.forEach`, `Etl.changes`, `Etl.previous`, `Diff`, `Sink.fileWithPrevious`,
`Engine.HandleRead`, `Engine.Events`, `Engine.OnEvent`, `Step.Reads`, `Step.Ran` and `Step.Why`.

## Build and test

```text
dotnet test FeTL.slnx -c Release
```

The library targets .NET 10. It has one package reference: FsHttp, for the HTTP requests. The tests use MSTest,
and DuckDB.NET for the DuckDB example. The tests of the processes need Linux with `bash`: they read `/proc` and
use GNU `cp`.

To release a version, push a tag such as `v0.1.0`. The Release workflow runs the tests, packs that version and
pushes it to nuget.org with the `NUGET_TOKEN` secret of the repository.

## Licence

FeTL is under the MIT License: see [LICENSE](LICENSE).

