module FeTL.Tests.HttpTests

open System
open System.Collections.Concurrent
open System.Diagnostics
open System.IO
open System.Net
open System.Net.Http
open System.Net.Sockets
open System.Text
open System.Threading
open System.Threading.Tasks
open Microsoft.VisualStudio.TestTools.UnitTesting
open FsHttp
open FeTL
open FeTL.Tests.Support

let private freePort () : int =
    let listener = new TcpListener(IPAddress.Loopback, 0)
    listener.Start()
    let port = (listener.LocalEndpoint :?> IPEndPoint).Port
    listener.Stop()
    port

/// A server for one test. `handle` gets each request and its number for its method and path, from 1.
type TestServer(handle: HttpListenerContext -> int -> Task) =
    let port = freePort ()
    let listener = new HttpListener()
    let requests = ConcurrentQueue<string>()
    let numbers = ConcurrentDictionary<string, int>()

    do
        listener.Prefixes.Add $"http://localhost:{port}/"
        listener.Start()

        Task.Run(fun () ->
            task {
                try
                    while listener.IsListening do
                        let! context = listener.GetContextAsync()

                        Task.Run(fun () ->
                            task {
                                let line = $"{context.Request.HttpMethod} {context.Request.Url.AbsolutePath}"
                                requests.Enqueue line
                                let number = numbers.AddOrUpdate(line, 1, (fun _ count -> count + 1))

                                try
                                    do! handle context number
                                    context.Response.Close()
                                with _ ->
                                    // The test closed the connection, or the client went away.
                                    ()
                            }
                            :> Task)
                        |> ignore
                with _ ->
                    ()
            }
            :> Task)
        |> ignore

    member _.Url(path: string) = $"http://localhost:{port}{path}"

    /// The method and the path of each request, in the sequence of their arrival.
    member _.Requests = List.ofSeq requests
    member _.Count(line: string) = requests |> Seq.filter (fun request -> request = line) |> Seq.length

    interface IDisposable with
        member _.Dispose() = listener.Stop()

/// Sends a status and a text. A HEAD request gets the length and no body.
let private respond (context: HttpListenerContext) (status: int) (body: string) : Task =
    task {
        let bytes = Encoding.UTF8.GetBytes body
        context.Response.StatusCode <- status
        context.Response.ContentLength64 <- int64 bytes.Length

        if context.Request.HttpMethod <> "HEAD" then
            do! context.Response.OutputStream.WriteAsync(bytes, 0, bytes.Length)
    }

let private quick = HttpPolicy(retries = 3, firstDelay = TimeSpan.FromMilliseconds 10.0)
let private get (url: string) : IToRequest = http { GET url }
let private headOf (url: string) : IToRequest = http { HEAD url }
let private readText (blob: Blob) = File.ReadAllText blob.Uri

[<TestClass>]
type HttpTests() =

    [<TestMethod>]
    member _.ASecondRunSendsOnlyTheHeadRequest() =
        let etag = ref "\"v1\""
        let content = ref "the first body"

        use server =
            new TestServer(fun context _ ->
                context.Response.Headers["ETag"] <- etag.Value
                respond context 200 content.Value)

        let store = LocalStore(tempFolder ())
        let head = quick.Head("file-head", server.Url "/file", headOf)
        let file = quick.Download("file", head, store, "txt", get)

        Assert.AreEqual("the first body", readText (wait (Engine().Run file)))
        Assert.AreEqual<string list>([ "HEAD /file"; "GET /file" ], server.Requests)

        // The value of the source is the same: no download.
        Assert.AreEqual("the first body", readText (wait (Engine().Run file)))
        Assert.AreEqual<string list>([ "HEAD /file"; "GET /file"; "HEAD /file" ], server.Requests)

        // The server has a different file.
        etag.Value <- "\"v2\""
        content.Value <- "the second body"
        Assert.AreEqual("the second body", readText (wait (Engine().Run file)))
        Assert.AreEqual(2, server.Count "GET /file")

        let stamp = wait (Engine().Run head)
        Assert.AreEqual({ Url = server.Url "/file"; ETag = "\"v2\""; LastModified = ""; Length = 15L }, stamp)

    [<TestMethod>]
    member _.AStatusThatStaysIsAFailureWithNoRetry() =
        use server = new TestServer(fun context _ -> respond context 404 "no such file")
        let store = LocalStore(tempFolder ())
        let file = quick.Fetch("missing", server.Url "/missing", Source.eachRun, store, "txt", get)
        let failure = failureOf (fun () -> Engine().Run file)
        Assert.AreEqual("missing", (failure :?> NodeFailedException).Node.Name)
        let cause = failure.InnerException :?> HttpFailedException
        Assert.AreEqual(HttpStatusCode.NotFound, cause.Status)
        StringAssert.Contains(cause.Message, "404")
        Assert.AreEqual<string list>([ "GET /missing" ], server.Requests)
        Assert.AreEqual(0, Directory.GetFiles(store.Root, "*", SearchOption.AllDirectories).Length)

        // The source of a file that is not there fails in the same way.
        let head = quick.Head("missing-head", server.Url "/missing", headOf)
        Assert.IsInstanceOfType<HttpFailedException>((failureOf (fun () -> Engine().Run head)).InnerException) |> ignore

    [<TestMethod>]
    member _.AFailureThatGoesAwayGetsARetry() =
        use server =
            new TestServer(fun context number ->
                if number < 3 then respond context 503 "busy" else respond context 200 "the body")

        let store = LocalStore(tempFolder ())
        let file = quick.Fetch("flaky", server.Url "/flaky", Source.eachRun, store, "txt", get)
        Assert.AreEqual("the body", readText (wait (Engine().Run file)))
        Assert.AreEqual(3, server.Count "GET /flaky")

        // After the last retry, the status is the failure of the node.
        use down = new TestServer(fun context _ -> respond context 503 "down")
        let never = quick.Fetch("down", down.Url "/down", Source.eachRun, store, "txt", get)
        let failure = failureOf (fun () -> Engine().Run never)
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, (failure.InnerException :?> HttpFailedException).Status)
        Assert.AreEqual(4, down.Count "GET /down")

    [<TestMethod>]
    member _.TheServerCanGiveTheDelayOfARetry() =
        use server =
            new TestServer(fun context number ->
                if number = 1 then
                    context.Response.Headers["Retry-After"] <- "1"
                    respond context 429 "slow down"
                else
                    respond context 200 "the body")

        let store = LocalStore(tempFolder ())
        let file = quick.Fetch("limited", server.Url "/limited", Source.eachRun, store, "txt", get)
        let watch = Stopwatch.StartNew()
        Assert.AreEqual("the body", readText (wait (Engine().Run file)))
        // The delay of the policy is 10 ms: the delay was the second that the server asked for.
        Assert.IsTrue(watch.Elapsed >= TimeSpan.FromMilliseconds 900.0, $"{watch.ElapsedMilliseconds} ms")

    [<TestMethod>]
    member _.ADownloadThatStopsStartsAgain() =
        use server =
            new TestServer(fun context number ->
                task {
                    let bytes = Encoding.UTF8.GetBytes "a complete body"
                    context.Response.ContentLength64 <- int64 bytes.Length

                    if number = 1 then
                        // A part of the body, and then the connection closes.
                        do! context.Response.OutputStream.WriteAsync(bytes, 0, 5)
                        do! context.Response.OutputStream.FlushAsync()
                        context.Response.Abort()
                    else
                        do! context.Response.OutputStream.WriteAsync(bytes, 0, bytes.Length)
                })

        let store = LocalStore(tempFolder ())
        let file = quick.Fetch("cut", server.Url "/cut", Source.eachRun, store, "txt", get)
        Assert.AreEqual("a complete body", readText (wait (Engine().Run file)))
        Assert.AreEqual(2, server.Count "GET /cut")

    [<TestMethod>]
    member _.AConnectionThatFailsGetsARetry() =
        // A server that closes the first two connections with no answer, and then answers.
        let port = freePort ()
        let listener = new TcpListener(IPAddress.Loopback, port)
        listener.Start()
        let connections = ref 0

        let serving =
            Task.Run(fun () ->
                task {
                    let mutable answered = false

                    while not answered do
                        use! client = listener.AcceptTcpClientAsync()

                        if Interlocked.Increment connections >= 3 then
                            use stream = client.GetStream()
                            let buffer = Array.zeroCreate<byte> 4096
                            let! _ = stream.ReadAsync(buffer, 0, buffer.Length)
                            let answer = Encoding.ASCII.GetBytes "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nthe body"
                            do! stream.WriteAsync(answer, 0, answer.Length)
                            answered <- true
                }
                :> Task)

        let store = LocalStore(tempFolder ())
        let file = quick.Fetch("reset", $"http://localhost:{port}/reset", Source.eachRun, store, "txt", get)
        Assert.AreEqual("the body", readText (wait (Engine().Run file)))
        Assert.AreEqual(3, connections.Value)
        serving.Wait(TimeSpan.FromSeconds 5.0) |> ignore
        listener.Stop()

        // A server that is not there: the failure of the connection is the failure of the node.
        let nobody = quick.Fetch("nobody", $"http://localhost:{freePort ()}/x", Source.eachRun, store, "txt", get)
        let failure = failureOf (fun () -> Engine().Run nobody)
        Assert.IsInstanceOfType<HttpRequestException> failure.InnerException |> ignore

    [<TestMethod>]
    member _.SendRetriesOnlyARequestThatIsSafeToSendAgain() =
        use server =
            new TestServer(fun context number ->
                match context.Request.Url.AbsolutePath with
                | "/busy" -> if number < 2 then respond context 503 "busy" else respond context 200 "ok"
                | _ -> respond context 404 "no")

        let status (name: string) (request: IToRequest) =
            Etl.calc name () (etl {
                let! response = quick.Send request
                return int response.statusCode
            })

        // A GET gets a retry.
        Assert.AreEqual(200, wait (Engine().Run(status "get" (http { GET(server.Url "/busy") }))))
        Assert.AreEqual(2, server.Count "GET /busy")

        // A POST that failed can have its effect already: no retry.
        let failure = failureOf (fun () -> Engine().Run(status "post" (http { POST(server.Url "/busy") })))
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, (failure.InnerException :?> HttpFailedException).Status)
        Assert.AreEqual(1, server.Count "POST /busy")

        // A status that stays is the result, with no retry and no failure.
        Assert.AreEqual(404, wait (Engine().Run(status "other" (http { GET(server.Url "/other") }))))
        Assert.AreEqual(1, server.Count "GET /other")

    [<TestMethod>]
    member _.ThePolicyLimitsTheRequestsAtTheSameTime() =
        let now = ref 0
        let most = ref 0

        use server =
            new TestServer(fun context _ ->
                task {
                    let count = Interlocked.Increment now
                    lock most (fun () -> most.Value <- max most.Value count)
                    do! Task.Delay 100
                    Interlocked.Decrement now |> ignore
                    do! respond context 200 "body"
                })

        let policy = HttpPolicy(maxRequests = 3)
        let store = LocalStore(tempFolder ())
        let files = Array.init 12 (fun index -> policy.Fetch("many", server.Url $"/file{index}", Source.eachRun, store, "txt", get))

        let all =
            Etl.calc "all" files (etl {
                let! blobs = files
                return blobs.Length
            })

        Assert.AreEqual(12, wait (Engine().Run all))
        Assert.IsTrue(most.Value <= 3, $"{most.Value} requests at the same time")
        Assert.IsTrue(most.Value >= 2, "the requests did not run at the same time")

    [<TestMethod>]
    member _.ACancellationStopsADownloadAndADelay() =
        let started = new SemaphoreSlim(0)

        use server =
            new TestServer(fun context _ ->
                task {
                    match context.Request.Url.AbsolutePath with
                    | "/slow" ->
                        context.Response.SendChunked <- true
                        let chunk = Array.create 1000 (byte 'x')
                        started.Release() |> ignore

                        for _ in 1..600 do
                            do! context.Response.OutputStream.WriteAsync(chunk, 0, chunk.Length)
                            do! context.Response.OutputStream.FlushAsync()
                            do! Task.Delay 50
                    | _ ->
                        started.Release() |> ignore
                        do! respond context 503 "down"
                })

        let store = LocalStore(tempFolder ())

        let cancelled (file: Node<Blob>) =
            use source = new CancellationTokenSource()
            let work = Engine(cancellationToken = source.Token).Run file
            // With a pool of one thread, the server gets the request some seconds after the start of the run:
            // see `pause`.
            Assert.IsTrue(wait (started.WaitAsync(TimeSpan.FromSeconds 60.0)))
            let watch = Stopwatch.StartNew()
            source.Cancel()
            let failure = failureOf (fun () -> work)
            Assert.IsInstanceOfType<OperationCanceledException> failure |> ignore
            Assert.IsTrue(watch.Elapsed < TimeSpan.FromSeconds 5.0)

        // The body takes 30 s.
        cancelled (quick.Fetch("slow", server.Url "/slow", Source.eachRun, store, "txt", get))
        // The delay before the retry is 10 minutes.
        let patient = HttpPolicy(firstDelay = TimeSpan.FromMinutes 10.0)
        cancelled (patient.Fetch("down", server.Url "/down", Source.eachRun, store, "txt", get))

        // The engine does not wait for a write of the store after a cancellation. The write stops a moment
        // later, and the store then keeps no file and no part of a file.
        let files () = if Directory.Exists store.Root then Directory.GetFiles(store.Root, "*.txt", SearchOption.AllDirectories).Length else 0
        let watch = Stopwatch.StartNew()

        while files () > 0 && watch.Elapsed < TimeSpan.FromSeconds 5.0 do
            pause 20

        Assert.AreEqual(0, files ())

    [<TestMethod>]
    member _.AServerThatSaysNothingAboutItsFileNeedsASourceOfTime() =
        use server =
            new TestServer(fun context _ ->
                task {
                    // No ETag, no time and no length.
                    context.Response.SendChunked <- true

                    if context.Request.HttpMethod <> "HEAD" then
                        let bytes = Encoding.UTF8.GetBytes "always the same"
                        do! context.Response.OutputStream.WriteAsync(bytes, 0, bytes.Length)
                })

        let store = LocalStore(tempFolder ())
        let counter = Counter()
        let head = quick.Head("bare-head", server.Url "/bare", headOf)
        StringAssert.Contains((failureOf (fun () -> Engine().Run head)).Message, "Source.every")

        // One download in each period.
        let hourly = quick.Fetch("hourly", server.Url "/bare", Source.every (TimeSpan.FromHours 1.0), store, "txt", get)
        Assert.AreEqual("always the same", readText (wait (Engine().Run hourly)))
        wait (Engine().Run hourly) |> ignore
        Assert.AreEqual(1, server.Count "GET /bare")

        // One download in each run. The body is the same, thus the node after it runs one time.
        let always = quick.Fetch("always", server.Url "/bare", Source.eachRun, store, "txt", get)

        let length =
            Etl.node "length" always (Sink.file store json) (etl {
                let! blob = always
                counter.Ran "length"
                return (readText blob).Length
            })

        Assert.AreEqual(15, wait (Engine().Run length))
        Assert.AreEqual(15, wait (Engine().Run length))
        Assert.AreEqual(3, server.Count "GET /bare")
        Assert.AreEqual(1, counter["length"])

    [<TestMethod>]
    member _.TheNodesOfTheModuleUseTheDefaultPolicy() =
        use server =
            new TestServer(fun context _ ->
                context.Response.Headers["ETag"] <- "\"a\""
                respond context 200 "body")

        let store = LocalStore(tempFolder ())
        let head = Http.head "default-head" (server.Url "/a") headOf
        let file = Http.download "default" head store "txt" get
        let fetched = Http.fetch "default-fetch" (server.Url "/b") Source.eachRun store "txt" get
        Assert.AreEqual("body", readText (wait (Engine().Run file)))
        Assert.AreEqual("body", readText (wait (Engine().Run fetched)))

    [<TestMethod>]
    member _.Transient503DoesNotClobberExistingOutputOrStamp() =
        let mode = ref "ok-v1"
        let mutable deletes = 0

        use server =
            new TestServer(fun context _ ->
                match mode.Value with
                | "ok-v1" -> respond context 200 "version-1"
                | "always-503" -> respond context 503 "unavailable"
                | "flaky-v2" ->
                    mode.Value <- "ok-v2"
                    respond context 503 "try again"
                | _ -> respond context 200 "version-2")

        let inner = LocalStore(tempFolder ()) :> IStore

        let trackedStore =
            { new IStore with
                member _.Uri key = inner.Uri key
                member _.Exists(key, ct) = inner.Exists(key, ct)
                member _.TryOpenRead(key, ct) = inner.TryOpenRead(key, ct)
                member _.OpenRead(key, ct) = inner.OpenRead(key, ct)
                member _.Write(key, write, ct) = inner.Write(key, write, ct)
                member _.WriteAt(key, write, ct) = inner.WriteAt(key, write, ct)
                member _.Import(key, file, take, ct) = inner.Import(key, file, take, ct)

                member _.Delete(key, ct) =
                    Interlocked.Increment(&deletes) |> ignore
                    inner.Delete(key, ct) }

        let trigger = Etl.param<int> "trigger"
        let fetched = quick.Fetch("feed", server.Url "/feed", trigger, trackedStore, "txt", get)

        let run (n: int) =
            let engine = Engine()
            engine.Set(trigger, n)
            engine.Run fetched

        // First run succeeds and stores "version-1" with a valid stamp.
        let first = wait (run 1)
        Assert.AreEqual("version-1", readText first)
        let deletesAfterFirst = deletes

        // Second run hits persistent 503s: must fail WITHOUT clearing the existing stamp or file!
        mode.Value <- "always-503"
        let failure = failureOf (fun () -> run 2)
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, (failure.InnerException :?> HttpFailedException).Status)
        Assert.AreEqual(deletesAfterFirst, deletes, "503 failure must not call Stamp.clear.")
        Assert.AreEqual("version-1", readText first)
        Assert.IsTrue((wait (Stamp.read trackedStore first.Key CancellationToken.None)).IsSome)

        // Third run hits one 503 then succeeds with 200 "version-2": stamp cleared only once after 200.
        mode.Value <- "flaky-v2"
        let updated = wait (run 3)
        Assert.AreEqual("version-2", readText updated)
        Assert.AreEqual(deletesAfterFirst + 1, deletes)
