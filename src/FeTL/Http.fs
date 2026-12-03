namespace FeTL

open System
open System.IO
open System.Net
open System.Net.Http
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Tasks
open FsHttp

/// What a server says about a file without downloading it: the value of `Http.head`.
type HttpStamp =
    { Url: string
      /// The ETag of the file, or an empty string.
      ETag: string
      /// The Last-Modified timestamp of the file, or an empty string.
      LastModified: string
      /// The Content-Length of the file, or -1.
      Length: int64 }

/// A request received a non-success HTTP status code.
type HttpFailedException(url: string, status: HttpStatusCode, retryAfter: TimeSpan option) =
    inherit Exception($"The request got the status {int status} ({status}): {url}")
    member _.Url = url
    member _.Status = status
    /// The delay requested by the server's `Retry-After` header, if present.
    member _.RetryAfter = retryAfter

/// Retries and concurrency limit for a group of HTTP nodes. Use one policy per upstream host.
[<Sealed>]
type HttpPolicy(?retries: int, ?firstDelay: TimeSpan, ?maxRequests: int) =
    let retries = defaultArg retries 3
    let firstDelay = defaultArg firstDelay (TimeSpan.FromSeconds 1.0)
    let gate = new SemaphoreSlim(defaultArg maxRequests 8)

    static let shared = HttpPolicy()

    static let transientStatuses =
        set
            [ HttpStatusCode.RequestTimeout
              HttpStatusCode.TooManyRequests
              HttpStatusCode.InternalServerError
              HttpStatusCode.BadGateway
              HttpStatusCode.ServiceUnavailable
              HttpStatusCode.GatewayTimeout ]

    static let safeMethods = set [ "GET"; "HEAD"; "PUT"; "DELETE"; "OPTIONS" ]

    static let isSafeMethod (request: IToRequest) : bool =
        match request.ToRequest().header.target.method with
        | Some verb -> safeMethods.Contains(verb.Method.ToUpperInvariant())
        | None -> true

    static let failureOf (url: string) (response: Response) : HttpFailedException =
        let retryAfter =
            match response.headers.RetryAfter with
            | null -> None
            | header when header.Delta.HasValue -> Some header.Delta.Value
            | header when header.Date.HasValue -> Some(max TimeSpan.Zero (header.Date.Value - DateTimeOffset.UtcNow))
            | _ -> None

        HttpFailedException(url, response.statusCode, retryAfter)

    static let isSuccess (response: Response) = int response.statusCode >= 200 && int response.statusCode < 300

    static let asIToRequest (req: Request) : IToRequest =
        { new IToRequest with member _.ToRequest() = req }

    static let send (request: IToRequest) (token: CancellationToken) : Task<Response> =
        let req = request.ToRequest()
        let existing = req.config.cancellationToken

        let invoke () =
            if not existing.CanBeCanceled then
                Request.sendTAsync (asIToRequest { req with config = { req.config with cancellationToken = token } })
            elif not token.CanBeCanceled then
                Request.sendTAsync request
            else
                task {
                    use linked = CancellationTokenSource.CreateLinkedTokenSource(existing, token)
                    return! Request.sendTAsync (asIToRequest { req with config = { req.config with cancellationToken = linked.Token } })
                }

        task {
            try
                return! invoke ()
            with :? AggregateException as wrapped ->
                let flat = wrapped.Flatten()

                if flat.InnerExceptions.Count = 1 then
                    ExceptionDispatchInfo.Throw flat.InnerExceptions[0]
                    return Unchecked.defaultof<Response>
                else
                    ExceptionDispatchInfo.Throw wrapped
                    return Unchecked.defaultof<Response>
        }

    /// 3 retries, 1 second initial delay, and at most 8 concurrent requests.
    static member Default: HttpPolicy = shared

    member private _.Transient(failure: exn, token: CancellationToken) : TimeSpan option option =
        match failure with
        | :? HttpFailedException as failed when transientStatuses.Contains failed.Status -> Some failed.RetryAfter
        | :? HttpRequestException
        | :? IOException -> Some None
        | :? OperationCanceledException when not token.IsCancellationRequested -> Some None
        | _ -> None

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
                        let own = firstDelay.TotalMilliseconds * Math.Pow(2.0, float attempt) * (1.0 + Random.Shared.NextDouble() / 4.0)
                        attempt <- attempt + 1
                        do! Task.Delay(defaultArg serverDelay (TimeSpan.FromMilliseconds own), token)
                    | _ -> ExceptionDispatchInfo.Throw failure

            return result
        }

    /// Sends a request and returns the response on 2xx; otherwise raises `HttpFailedException`.
    member internal policy.SendChecked(request: IToRequest, url: string, token: CancellationToken) : Task<Response> =
        let safe = isSafeMethod request

        policy.Attempt(
            safe,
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

    /// Sends a request with this policy's concurrency limit and retries (for safe HTTP methods only).
    /// Non-transient non-2xx statuses (e.g. 404) are returned directly; transient failures raise `HttpFailedException` after retries.
    member policy.Send(request: IToRequest) : Etl<Response> =
        etl {
            let! token = Etl.cancellationToken
            let target = request.ToRequest().header.target
            let url = defaultArg target.address ""
            let safe = isSafeMethod request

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

    /// A source probing `url` with a HEAD request. Fails if the server supplies none of ETag, Last-Modified, or Content-Length.
    member policy.Head(name: string, url: string, request: string -> IToRequest) : Node<HttpStamp> =
        Etl.source name url (etl {
            let! token = Etl.cancellationToken
            let! response = policy.SendChecked(request url, url, token)

            let stamp =
                try
                    { Url = url
                      ETag =
                        match response.headers.ETag with
                        | null -> ""
                        | tag -> tag.ToString()
                      LastModified =
                        let time = response.content.Headers.LastModified
                        if time.HasValue then time.Value.ToString "O" else ""
                      Length = response.content.Headers.ContentLength.GetValueOrDefault -1L }
                finally
                    response.dispose ()

            if stamp.ETag = "" && stamp.LastModified = "" && stamp.Length < 0L then
                invalidOp $"The server gave no ETag, no time of the last change and no length for {url}. Use Fetch with a source of time, for example Source.every."

            return stamp
        })

    member private policy.Body(name: string, args: 'A, address: Etl<string>, store: IStore, ext: string, request: string -> IToRequest) : Node<Blob> =
        Etl.file name args store ext (fun out ->
            etl {
                let! url = address
                let! token = Etl.cancellationToken
                let initial = request url
                let safe = isSafeMethod initial
                let mutable firstAttempt = true

                // Verify the HTTP response before calling `out.Write` so transient failures never clear an existing stamp.
                do!
                    policy.Attempt(
                        safe,
                        token,
                        fun () ->
                            task {
                                let req =
                                    if firstAttempt then
                                        firstAttempt <- false
                                        initial
                                    else
                                        request url

                                let! response = send req token

                                try
                                    if not (isSuccess response) then
                                        raise (failureOf url response)

                                    use! body = Response.toStreamTAsync token response
                                    do! out.Write(fun stream -> body.CopyToAsync(stream, token))
                                finally
                                    response.dispose ()
                            }
                    )
            })

    /// Downloads the body of `head`'s URL into `store` whenever the `Head` stamp changes.
    member policy.Download(name: string, head: Node<HttpStamp>, store: IStore, ext: string, request: string -> IToRequest) : Node<Blob> =
        let address =
            etl {
                let! stamp = head
                return stamp.Url
            }

        policy.Body(name, head, address, store, ext, request)

    /// Downloads `url` into `store` whenever `trigger` changes (e.g. `Source.every`). Identical bodies stop downstream rebuilds.
    member policy.Fetch(name: string, url: string, trigger: Node, store: IStore, ext: string, request: string -> IToRequest) : Node<Blob> =
        policy.Body(name, (url, trigger), etl { return url }, store, ext, request)

/// HTTP nodes using `HttpPolicy.Default`.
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
