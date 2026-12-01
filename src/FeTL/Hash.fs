namespace FeTL

open System
open System.Collections
open System.Collections.Concurrent
open System.Collections.Generic
open System.Globalization
open System.IO
open System.Security.Cryptography
open System.Text
open Microsoft.FSharp.Reflection

/// A SHA-256 hash, as 64 hexadecimal characters in lower case.
[<Struct>]
type Hash =
    | Hash of string

    member h.Value = let (Hash text) = h in text

    /// The first 16 characters: the part of the hash that a file name shows.
    member h.Short = h.Value.Substring(0, 16)

    override h.ToString() = h.Value

/// A value that gives its own text for a hash. A node is such a value.
type IHashable =
    /// The text that identifies the value. Equal values must give equal text in each run of each process.
    abstract HashText: string

/// The canonical text of a value: the text that `Hash.ofValue` hashes.
// The text must be the same in each process and for each build of the program. Thus it has no type name of a
// record (an anonymous record has a name that the compiler makes), no `GetHashCode`, and no text of the culture.
module internal Canonical =
    type Shape =
        | Record of names: string[] * read: (obj -> obj[])
        | Union of read: (obj -> string * obj[])
        | Tuple of read: (obj -> obj[])
        | Pair of key: (obj -> obj) * value: (obj -> obj)
        | Unordered
        | Sequence
        | Opaque

    let private shapes = ConcurrentDictionary<Type, Shape>()

    let private unordered =
        [ typedefof<Dictionary<_, _>>; typedefof<HashSet<_>>; typedefof<ConcurrentDictionary<_, _>> ]

    let private shapeOfType (t: Type) : Shape =
        let definition = if t.IsGenericType then t.GetGenericTypeDefinition() else null

        if FSharpType.IsTuple t then
            Tuple(FSharpValue.PreComputeTupleReader t)
        elif definition = typedefof<KeyValuePair<_, _>> then
            let key = t.GetProperty "Key"
            let value = t.GetProperty "Value"
            Pair(key.GetValue, value.GetValue)
        elif not (isNull definition) && List.contains definition unordered then
            Unordered
        elif typeof<IEnumerable>.IsAssignableFrom t then
            // Before the test for a union: an F# list is a union, and a long list must not be a deep recursion.
            Sequence
        elif FSharpType.IsRecord(t, true) then
            let names = FSharpType.GetRecordFields(t, true) |> Array.map (fun field -> field.Name)
            Record(names, FSharpValue.PreComputeRecordReader(t, true))
        elif FSharpType.IsUnion(t, true) then
            Union(fun x ->
                let case, fields = FSharpValue.GetUnionFields(x, t, true)
                case.Name, fields)
        else
            Opaque

    let shapeOf (t: Type) : Shape = shapes.GetOrAdd(t, shapeOfType)

    let private invariant = CultureInfo.InvariantCulture

    /// The tag and the text of a value with no parts, or null for a value of a different type.
    let scalar (x: obj) : struct (string * string) =
        match x with
        | :? string as v -> struct ("s", v)
        | :? bool as v -> struct ("b", (if v then "1" else "0"))
        | :? int as v -> struct ("i32", v.ToString invariant)
        | :? int64 as v -> struct ("i64", v.ToString invariant)
        | :? float as v -> struct ("f64", v.ToString("R", invariant))
        | :? float32 as v -> struct ("f32", v.ToString("R", invariant))
        | :? decimal as v -> struct ("dec", v.ToString invariant)
        | :? byte as v -> struct ("u8", v.ToString invariant)
        | :? sbyte as v -> struct ("i8", v.ToString invariant)
        | :? int16 as v -> struct ("i16", v.ToString invariant)
        | :? uint16 as v -> struct ("u16", v.ToString invariant)
        | :? uint32 as v -> struct ("u32", v.ToString invariant)
        | :? uint64 as v -> struct ("u64", v.ToString invariant)
        | :? char as v -> struct ("c", string v)
        | :? Guid as v -> struct ("guid", v.ToString "N")
        | :? DateOnly as v -> struct ("date", v.ToString("yyyy-MM-dd", invariant))
        | :? TimeOnly as v -> struct ("time", v.Ticks.ToString invariant)
        | :? TimeSpan as v -> struct ("span", v.Ticks.ToString invariant)
        | :? DateTime as v -> struct ("dt", v.ToString("yyyy-MM-ddTHH:mm:ss.fffffff", invariant) + string (int v.Kind))
        | :? DateTimeOffset as v -> struct ("dto", v.ToString("yyyy-MM-ddTHH:mm:ss.fffffffzzz", invariant))
        | :? Enum as v -> struct ("enum", v.ToString "D")
        | _ -> struct (null, null)

    let private digest (bytes: byte[]) : string = Convert.ToHexStringLower(SHA256.HashData bytes)

    let rec write (text: StringBuilder) (visit: obj -> unit) (x: obj) : unit =
        match x with
        | null -> text.Append '~' |> ignore // also `None` and `()`
        | :? IHashable as hashable ->
            visit x
            text.Append('#').Append(hashable.HashText).Append(';') |> ignore
        | _ ->
            let struct (tag, value) = scalar x

            if not (isNull tag) then
                // The length makes the text of two values different from the text of one value.
                text.Append(tag).Append(':').Append(value.Length).Append(':').Append(value) |> ignore
            else
                let t = x.GetType()

                if t.IsArray && t.GetElementType().IsPrimitive then
                    // An array of numbers can be large: its text is the hash of its bytes.
                    let source = x :?> Array
                    let bytes = Array.zeroCreate<byte> (Buffer.ByteLength source)
                    Buffer.BlockCopy(source, 0, bytes, 0, bytes.Length)
                    text.Append("raw:").Append(t.GetElementType().Name).Append(':').Append(digest bytes).Append(';')
                    |> ignore
                else
                    match shapeOf t with
                    | Tuple read -> group text visit '(' ')' (read x)
                    | Pair(key, value) -> group text visit '(' ')' [| key x; value x |]
                    | Sequence ->
                        text.Append '[' |> ignore

                        for item in x :?> IEnumerable do
                            write text visit item

                        text.Append ']' |> ignore
                    | Record(names, read) ->
                        text.Append '{' |> ignore

                        // In the sequence of the names: a record and an anonymous record with the same fields
                        // are equal, and a new sequence of the fields in the source does not change the hash.
                        for name, value in Array.zip names (read x) |> Array.sortWith (fun (a, _) (b, _) -> String.CompareOrdinal(a, b)) do
                            text.Append(name).Append('=') |> ignore
                            write text visit value

                        text.Append '}' |> ignore
                    | Union read ->
                        let case, fields = read x
                        text.Append('<').Append(case) |> ignore
                        Array.iter (write text visit) fields
                        text.Append '>' |> ignore
                    | Unordered ->
                        invalidArg
                            "value"
                            $"FeTL cannot hash a value of type {t.Name}: the sequence of its items is not constant. Use a Map, a Set, a list or an array."
                    | Opaque ->
                        invalidArg
                            "value"
                            $"FeTL cannot hash a value of type {t.FullName}. Use a record, a union, a tuple or a collection of these, or implement IHashable."

    and private group text visit (first: char) (last: char) (items: obj[]) =
        text.Append first |> ignore
        Array.iter (write text visit) items
        text.Append last |> ignore

    /// The short text of the arguments of a node, for a file name: `AAPL_20`, `symbol=AAPL_window=20`.
    /// A node in the arguments has no text: its hash is in the id.
    let rec label (x: obj) : string =
        let join (parts: string seq) = parts |> Seq.filter (fun part -> part <> "") |> String.concat "_"

        match x with
        | null -> ""
        | :? IHashable -> ""
        | :? DateTime as v when v.TimeOfDay = TimeSpan.Zero -> v.ToString("yyyy-MM-dd", invariant)
        | _ ->
            let struct (tag, value) = scalar x

            if not (isNull tag) then
                value
            else
                match shapeOf (x.GetType()) with
                | Tuple read -> read x |> Seq.map label |> join
                | Pair(key, value) -> join [ label (key x); label (value x) ]
                | Record(names, read) ->
                    Seq.map2 (fun name value -> (let text = label value in if text = "" then "" else $"{name}={text}")) names (read x)
                    |> join
                | Union read ->
                    let case, fields = read x
                    join (Seq.append [ case ] (Seq.map label fields))
                | Sequence ->
                    let items = x :?> IEnumerable |> Seq.cast<obj> |> Seq.truncate 5 |> Seq.map label |> Seq.toArray
                    if items.Length < 5 then join items else ""
                | Unordered
                | Opaque -> ""

    /// Makes a text safe as a part of a file name, with a maximum of 48 characters.
    let fileSafe (text: string) : string =
        let safe = text |> String.map (fun c -> if Char.IsAsciiLetterOrDigit c || "._=+-".Contains c then c else '-')
        (if safe.Length > 48 then safe.Substring(0, 48) else safe).Trim('-', '.')

module Hash =
    let ofBytes (bytes: byte[]) : Hash = Hash(Convert.ToHexStringLower(SHA256.HashData bytes))

    let ofText (text: string) : Hash = ofBytes (Encoding.UTF8.GetBytes text)

    /// The hash of the content of a stream, from its position to its end.
    let ofStream (stream: Stream) : Hash = Hash(Convert.ToHexStringLower(SHA256.HashData stream))

    /// The canonical text of a value. `visit` gets each `IHashable` value in it, in sequence.
    let internal canonicalWith (visit: obj -> unit) (value: 'T) : string =
        let text = StringBuilder()
        Canonical.write text visit (box value)
        text.ToString()

    /// The canonical text of a value: the text that `ofValue` hashes. Use it to find why two hashes are different.
    let canonical (value: 'T) : string = canonicalWith ignore value

    /// The hash of a value from its structure. The result is the same in each process.
    /// The value can be a number, a text, a date, an enumeration, a tuple, a record, a union, a list, an array, a
    /// Map, a Set, an `IHashable` value, or a structure of these. A different value, for example a function, is an
    /// error: a hash that is not constant would run a node again without a cause.
    let ofValue (value: 'T) : Hash = ofText (canonical value)

    /// One hash from a sequence of hashes.
    let combine (hashes: Hash seq) : Hash =
        hashes |> Seq.map (fun hash -> hash.Value) |> String.concat "," |> ofText
