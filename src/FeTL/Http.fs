namespace FeTL

open System
open System.IO
open System.Net
open System.Net.Http
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Tasks
open FsHttp

/// What a server says about a file with no download: the value of the source `Http.head`.
type HttpStamp =
    {
        Url: string
        /// The ETag of the file, or an empty text.
        ETag: string
        /// The time of the last change of the file, or an empty text.
        LastModified: string
        /// The length of the file, or -1.
        Length: int64
    }

/// A request got a status that is not a success.
type HttpFailedException(url: string, status: HttpStatusCode, retryAfter: TimeSpan option) =
    inherit Exception($"The request got the status {int status} ({status}): {url}")
    member _.Url = url
    member _.Status = status

    /// The time that the server asks the client to wait before the next request, if the server gave one.
    member _.RetryAfter = retryAfter

/// The retries and the limit for a group of HTTP nodes. Use one policy for one server.
/// `retries` is the number of new tries after a failure that can go away: 3 if it is not given.
/// `firstDelay` is the delay before the first retry: 1 second. It becomes two times as long after each retry.
/// `maxRequests` is the largest number of requests of this policy at the same time: 8.
[<Sealed>]
type HttpPolicy(?retries: int, ?firstDelay: TimeSpan, ?maxRequests: int) =
    let retries = defaultArg retries 3
    let firstDelay = defaultArg firstDelay (TimeSpan.FromSeconds 1.0)
    // Code that waits for a place uses no thread. The places are for the policy: two engines share them.
    let gate = new SemaphoreSlim(defaultArg maxRequests 8)

    static let shared = HttpPolicy()

    // The statuses of a failure that can go away. A different status gives the same answer to the same request.
    static let transientStatuses =
        set
            [ HttpStatusCode.RequestTimeout
              HttpStatusCode.TooManyRequests
              HttpStatusCode.InternalServerError
              HttpStatusCode.BadGateway
              HttpStatusCode.ServiceUnavailable
              HttpStatusCode.GatewayTimeout ]

    // A second request with one of these methods has the same effect on the server as one request. A POST that
    // failed can have its effect already.
    static let safeMethods = set [ "GET"; "HEAD"; "PUT"; "DELETE"; "OPTIONS" ]

    static let failureOf (url: string) (response: Response) : HttpFailedException =
        let retryAfter =
            match response.headers.RetryAfter with
            | null -> None
            | header when header.Delta.HasValue -> Some header.Delta.Value
            | header when header.Date.HasValue -> Some(max TimeSpan.Zero (header.Date.Value - DateTimeOffset.UtcNow))
            | _ -> None

        HttpFailedException(url, response.statusCode, retryAfter)

    static let isSuccess (response: Response) = int response.statusCode >= 200 && int response.statusCode < 300

    // The request stops with the token: FsHttp gives the token of the `async` to the request.
    // An `async` that waits for a task puts the failure of the task in an AggregateException. The policy must
    // see the failure itself, to know if it can go away.
    static let send (request: IToRequest) (token: CancellationToken) : Task<Response> =
        task {
            try
                return! Async.StartAsTask(Request.sendAsync request, cancellationToken = token)
            // `GetBaseException` gives the failure in an AggregateException that has one failure, also when that
            // exception is in a second one.
            with :? AggregateException as wrapped when not (wrapped.GetBaseException() :? AggregateException) ->
                ExceptionDispatchInfo.Throw(wrapped.GetBaseException())
                return Unchecked.defaultof<Response>
        }

    /// 3 retries, a first delay of 1 second, and 8 requests at the same time.
    static member Default: HttpPolicy = shared

    /// Says if a failure can go away, with the delay that the server asked for.
    member private _.Transient(failure: exn, token: CancellationToken) : TimeSpan option option =
        match failure with
        | :? HttpFailedException as failed when transientStatuses.Contains failed.Status -> Some failed.RetryAfter
        | :? HttpRequestException
        | :? IOException -> Some None
        // A timeout of the request, not the cancellation of the run.
        | :? OperationCanceledException when not token.IsCancellationRequested -> Some None
        | _ -> None

    /// Runs `work` with one place of the limit. After a failure that can go away, it waits and runs `work` again,
    /// if `safe` says that a second run is safe.
    member internal policy.Attempt(safe: bool, token: CancellationToken, work: unit -> Task<'R>) : Task<'R> =
        task {
            let mutable attempt = 0
            let mutable result = Unchecked.defaultof<'R>
            let mutable finished = false

            while not finished do
                let mutable failure: exn = null
                do! gate.WaitAsync token

                try
                    try
                        let! value = work ()
                        result <- value
                        finished <- true
                    with cause ->
                        failure <- cause
                finally
                    gate.Release() |> ignore

                if not finished then
                    match policy.Transient(failure, token) with
                    | Some serverDelay when safe && attempt < retries ->
                        // Two times as long after each retry, with a part by chance: many nodes that failed at
                        // the same time then do not all send again at the same time.
                        let own = firstDelay.TotalMilliseconds * Math.Pow(2.0, float attempt) * (1.0 + Random.Shared.NextDouble() / 4.0)
                        attempt <- attempt + 1
                        do! Task.Delay(defaultArg serverDelay (TimeSpan.FromMilliseconds own), token)
                    | _ -> ExceptionDispatchInfo.Throw failure

            return result
        }

    /// Sends a request and gives the response if its status is a success. A different status is a failure.
    member internal policy.SendChecked(request: IToRequest, url: string, token: CancellationToken) : Task<Response> =
        policy.Attempt(
            true,
            token,
            fun () ->
                task {
                    let! response = send request token

                    if not (isSuccess response) then
                        let failure = failureOf url response
                        response.dispose ()
                        raise failure

                    return response
                }
        )

    /// Sends a request with the retries and the limit of the policy: for code that uses FsHttp directly.
    /// The result is the response, also for a status such as 404. A status of a failure that can go away is a
    /// `HttpFailedException` after the retries. Only a request whose method is safe to send again gets a retry:
    /// GET, HEAD, PUT, DELETE and OPTIONS.
    member policy.Send(request: IToRequest) : Etl<Response> =
        etl {
            let! token = Etl.cancellationToken
            let target = request.ToRequest().header.target
            let url = defaultArg target.address ""

            let safe =
                match target.method with
                | Some verb -> safeMethods.Contains(verb.Method.ToUpperInvariant())
                | None -> true

            return!
                policy.Attempt(
                    safe,
                    token,
                    fun () ->
                        task {
                            let! response = send request token

                            if transientStatuses.Contains response.statusCode then
                                let failure = failureOf url response
                                response.dispose ()
                                raise failure

                            return response
                        }
                )
        }

    /// A source: one HEAD request. Its value changes when the server has a different file.
    /// `request` makes the request for the URL, thus a secret of the request is in no argument, no hash and no log.
    /// The source fails for a server that gives no ETag, no time of the last change and no length: its value would
    /// never change. For such a server, use `Fetch` with a source of time.
    member policy.Head(name: string, url: string, request: string -> IToRequest) : Node<HttpStamp> =
        Etl.source name url (etl {
            let! token = Etl.cancellationToken
            let! response = policy.SendChecked(request url, url, token)

            let stamp =
                { Url = url
                  ETag =
                    match response.headers.ETag with
                    | null -> ""
                    | tag -> tag.ToString()
                  LastModified =
                    let time = response.content.Headers.LastModified
                    if time.HasValue then time.Value.ToString "O" else ""
                  Length = response.content.Headers.ContentLength.GetValueOrDefault -1L }

            response.dispose ()

            if stamp.ETag = "" && stamp.LastModified = "" && stamp.Length < 0L then
                invalidOp $"The server gave no ETag, no time of the last change and no length for {url}. Use Fetch with a source of time, for example Source.every."

            return stamp
        })

    /// The node of a download. `args` are the arguments of the node, and `address` gives the URL in the code.
    member private policy.Body(name: string, args: 'A, address: Etl<string>, store: IStore, ext: string, request: string -> IToRequest) : Node<Blob> =
        Etl.file name args store ext (fun out ->
            etl {
                let! url = address
                let! token = Etl.cancellationToken

                // One try is the request and the copy of the body. The store keeps no part of a file, thus a
                // download that stops starts again from its start.
                do!
                    policy.Attempt(
                        true,
                        token,
                        fun () ->
                            out.Write(fun stream ->
                                task {
                                    let! response = send (request url) token

                                    try
                                        if not (isSuccess response) then
                                            raise (failureOf url response)

                                        use! body = Response.toStreamTAsync token response
                                        do! body.CopyToAsync(stream, token)
                                    finally
                                        response.dispose ()
                                })
                    )
            })

    /// A node that keeps the body of a GET request in a store, for a file with a `Head` source: the request is
    /// sent again when the value of that source changes. The body goes to the store as a stream.
    member policy.Download(name: string, head: Node<HttpStamp>, store: IStore, ext: string, request: string -> IToRequest) : Node<Blob> =
        let address =
            etl {
                let! stamp = head
                return stamp.Url
            }

        policy.Body(name, head, address, store, ext, request)

    /// The same node for a server that gives no ETag, no time and no length. `trigger` is the node that says when
    /// to send the request again, for example `Source.every period`. With the same body, the nodes after this
    /// node do not run.
    member policy.Fetch(name: string, url: string, trigger: Node, store: IStore, ext: string, request: string -> IToRequest) : Node<Blob> =
        policy.Body(name, (url, trigger), etl { return url }, store, ext, request)

/// The HTTP nodes with `HttpPolicy.Default`.
module Http =
    /// See `HttpPolicy.Head`.
    let head (name: string) (url: string) (request: string -> IToRequest) : Node<HttpStamp> =
        HttpPolicy.Default.Head(name, url, request)

    /// See `HttpPolicy.Download`.
    let download (name: string) (head: Node<HttpStamp>) (store: IStore) (ext: string) (request: string -> IToRequest) : Node<Blob> =
        HttpPolicy.Default.Download(name, head, store, ext, request)

    /// See `HttpPolicy.Fetch`.
    let fetch (name: string) (url: string) (trigger: Node) (store: IStore) (ext: string) (request: string -> IToRequest) : Node<Blob> =
        HttpPolicy.Default.Fetch(name, url, trigger, store, ext, request)
