module FeTL.Tests.HashTests

open System
open System.Collections
open System.Collections.Concurrent
open System.Collections.Frozen
open System.Collections.Generic
open System.Collections.Immutable
open Microsoft.VisualStudio.TestTools.UnitTesting
open FeTL

type Window = { Symbol: string; Days: int }

type Side =
    | Buy
    | Sell of limit: float

type CyclicBox = { mutable Next: CyclicBox option }

[<TestClass>]
type HashTests() =

    // The canonical text is the format of each id in each store. A change of this text gives each output a new
    // id, and each node runs again: change this test only for a new version of the format.
    [<TestMethod>]
    member _.TheCanonicalTextIsConstant() =
        let value = ("AAPL", 20, 0.5, { Symbol = "MSFT"; Days = 3 }, [ Buy; Sell 1.25 ], DateOnly(2026, 11, 27), (None: int option))

        Assert.AreEqual(
            "(s:4:AAPLi32:2:20f64:3:0.5{Days=i32:1:3Symbol=s:4:MSFT}[<Buy><Sellf64:4:1.25>]date:10:2026-11-27~)",
            Hash.canonical value
        )

        Assert.AreEqual(Hash.ofText (Hash.canonical value), Hash.ofValue value)
        Assert.AreEqual(64, (Hash.ofValue value).Value.Length)

    [<TestMethod>]
    member _.EqualStructuresHaveEqualHashes() =
        Assert.AreEqual(Hash.ofValue { Symbol = "A"; Days = 1 }, Hash.ofValue {| Symbol = "A"; Days = 1 |})
        Assert.AreEqual(Hash.ofValue (Map.ofList [ "a", 1; "b", 2 ]), Hash.ofValue (Map.ofList [ "b", 2; "a", 1 ]))
        Assert.AreEqual(Hash.ofValue [| 1.0; 2.0 |], Hash.ofValue [| 1.0; 2.0 |])

    [<TestMethod>]
    member _.DifferentValuesHaveDifferentHashes() =
        let hashes =
            [ Hash.ofValue 1
              Hash.ofValue 1L
              Hash.ofValue "1"
              Hash.ofValue (1, 2)
              Hash.ofValue [ 1; 2 ]
              Hash.ofValue ("ab", "c")
              Hash.ofValue ("a", "bc")
              Hash.ofValue [| 1.0; 2.0 |]
              Hash.ofValue [| 2.0; 1.0 |]
              Hash.ofValue Buy
              Hash.ofValue (Sell 1.0) ]

        Assert.AreEqual(hashes.Length, (List.distinct hashes).Length)

    [<TestMethod>]
    member _.AValueWithNoConstantHashIsAnError() =
        Assert.ThrowsExactly<ArgumentException>(fun () -> Hash.ofValue (fun (x: int) -> x + 1) |> ignore) |> ignore
        Assert.ThrowsExactly<ArgumentException>(fun () -> Hash.ofValue (Dictionary<string, int>()) |> ignore) |> ignore
        Assert.ThrowsExactly<ArgumentException>(fun () -> Hash.ofValue (obj ()) |> ignore) |> ignore

    [<TestMethod>]
    member _.UnorderedCollectionsAreRejected() =
        let immutableDict = ImmutableDictionary.CreateRange [ KeyValuePair("a", 1); KeyValuePair("b", 2) ]
        let frozenDict = [ KeyValuePair("a", 1); KeyValuePair("b", 2) ].ToFrozenDictionary()
        let hashtable = Hashtable()
        hashtable["a"] <- 1
        let bag = ConcurrentBag<int>([ 1; 2 ])

        Assert.ThrowsExactly<ArgumentException>(fun () -> Hash.ofValue immutableDict |> ignore) |> ignore
        Assert.ThrowsExactly<ArgumentException>(fun () -> Hash.ofValue frozenDict |> ignore) |> ignore
        Assert.ThrowsExactly<ArgumentException>(fun () -> Hash.ofValue hashtable |> ignore) |> ignore
        Assert.ThrowsExactly<ArgumentException>(fun () -> Hash.ofValue bag |> ignore) |> ignore

        // Ordered immutable/sorted collections remain hashable.
        Assert.AreEqual(
            Hash.ofValue (ImmutableSortedDictionary.CreateRange [ KeyValuePair("b", 2); KeyValuePair("a", 1) ]),
            Hash.ofValue (ImmutableSortedDictionary.CreateRange [ KeyValuePair("a", 1); KeyValuePair("b", 2) ])
        )

    [<TestMethod>]
    member _.MultiDimensionalPrimitiveArraysIncludeShapeInHash() =
        let a = Array2D.init 2 3 (fun r c -> r * 3 + c + 1)
        let b = Array2D.init 3 2 (fun r c -> r * 2 + c + 1)
        Assert.AreNotEqual(Hash.ofValue a, Hash.ofValue b)
        StringAssert.Contains(Hash.canonical a, "raw:Int32[2,3]:")
        StringAssert.Contains(Hash.canonical b, "raw:Int32[3,2]:")

    [<TestMethod>]
    member _.CyclicValuesThrowArgumentException() =
        let node = { Next = None }
        node.Next <- Some node
        Assert.ThrowsExactly<ArgumentException>(fun () -> Hash.ofValue node |> ignore) |> ignore

    [<TestMethod>]
    member _.ANodeInTheArgumentsIsADependency() =
        let source = Etl.source "numbers" 1 (etl { return 1 })
        let other = Etl.source "numbers" 2 (etl { return 1 })
        let make (dep: Node<int>) = Etl.calc "double" (dep, "x") (etl { return 2 })

        CollectionAssert.AreEqual([| source :> Node |], (make source).Deps)
        Assert.AreEqual((make source).Id, (make source).Id)
        Assert.AreNotEqual((make source).Id, (make other).Id)
        Assert.AreNotEqual((make source).Id, (Etl.calc "double-v2" (source, "x") (etl { return 2 })).Id)

    // A new version of FeTL must not build each output again. These are the ids that version 0.1.0 gave.
    [<TestMethod>]
    member _.TheIdOfANodeIsTheIdOfVersion010() =
        let source = Etl.source "numbers" 1 (etl { return 1 })
        let node = Etl.calc "double" (source, "x", 3) (etl { return 2 })
        Assert.AreEqual(Hash "197a3d14ee4e63fa38526214701c0c69827f03e8124332efa9c38e1d4b7eb17c", source.Id)
        Assert.AreEqual(Hash "c69e33a01ed24649b9d77c13e0150ede7e1738fece84c06c3da26831d5111a62", node.Id)

    [<TestMethod>]
    member _.TheLabelIsTheTextOfTheArguments() =
        let label args = (Etl.calc "n" args (etl { return 0 })).Label
        Assert.AreEqual("AAPL_20", label ("AAPL", 20))
        Assert.AreEqual("Symbol=AAPL_Days=20", label { Symbol = "AAPL"; Days = 20 })
        Assert.AreEqual("2026-11-27_Sell_1.5", label (DateOnly(2026, 11, 27), Sell 1.5))
        Assert.AreEqual("", label ())
        // A node has no text, and a character that is not safe in a file name becomes '-'.
        Assert.AreEqual("a-b", label (Etl.source "s" () (etl { return 0 }), "a/b"))

    [<TestMethod>]
    member _.TheSlotGivesTheNames() =
        let slot = { Name = "prices/daily"; Label = "AAPL"; Id = Hash.ofText "x" }
        Assert.AreEqual($"prices/daily/AAPL-{slot.Id.Short}.parquet", slot.Path "parquet")
        Assert.AreEqual($"prices/daily/{slot.Id.Short}.parquet", { slot with Label = "" }.Path "parquet")
        Assert.AreEqual($"prices_daily_{slot.Id.Short}", slot.Ident)
        Assert.AreEqual(16, slot.Id.Short.Length)
