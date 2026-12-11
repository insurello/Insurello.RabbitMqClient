module Insurello.RabbitMqClient.Tests.RpcTest

open Insurello.RabbitMqClient
open Xunit

let private managementApiClient =
    ManagementApiClient.init Helpers.managementPort Helpers.nodeEndpoints

let private startResponder
    (requestQueueName: string)
    (replyMessage: RabbitMqClient.Consumer.ReplyMessage)
    (connection: RabbitMqClient.Connection)
    : Async<unit> =
    connection
    |> RabbitMqClient.Consumer.init {
        queueName = requestQueueName
        bindings = []
        messageTimeToLive = None
        prefetchCount = 1us
        queueType = RabbitMqClient.Consumer.Quorum
        onMessageReceived =
            fun message ->
                async {
                    let! _ = message |> RabbitMqClient.Consumer.reply replyMessage

                    do! RabbitMqClient.Consumer.ack message
                }
    }
    |> Async.Ignore

[<Fact>]
let ``Request returns the decoded reply`` () =
    let requestQueueName = Helpers.uniqueName "rpc-decoded-reply-requests"

    async {
        try
            use! connection =
                Helpers.connectionConfig (Helpers.uniqueName "rpc-decoded-reply")
                |> RabbitMqClient.Connection.init Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance

            do!
                connection
                |> startResponder requestQueueName {
                    headers = []
                    body = RabbitMqClient.Consumer.Json """{"answer":42}"""
                }

            let! rpcClient = RabbitMqClient.RPC.init "TestRpcClient" connection

            let! result =
                rpcClient
                |> RabbitMqClient.RPC.request {
                    queue = requestQueueName
                    headers = []
                    body = RabbitMqClient.RPC.Json "{}"
                    timeout = System.TimeSpan.FromSeconds 10.
                    decodeResponse = RabbitMqClient.RPC.decodeUtf8Body (fun body -> Ok $"decoded %s{body}")
                }

            Assert.Equal (Ok """decoded {"answer":42}""", result)
        finally
            managementApiClient.deleteQueue requestQueueName |> Async.RunSynchronously
    }

[<Fact>]
let ``Request fails with ResponseDecodeFailed when the reply can't be decoded`` () =
    let requestQueueName = Helpers.uniqueName "rpc-undecodable-reply-requests"

    async {
        try
            use! connection =
                Helpers.connectionConfig (Helpers.uniqueName "rpc-undecodable-reply")
                |> RabbitMqClient.Connection.init Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance

            do!
                connection
                |> startResponder requestQueueName {
                    headers = []
                    body = RabbitMqClient.Consumer.Json "not json"
                }

            let! rpcClient = RabbitMqClient.RPC.init "TestRpcClient" connection

            let! result =
                rpcClient
                |> RabbitMqClient.RPC.request {
                    queue = requestQueueName
                    headers = []
                    body = RabbitMqClient.RPC.Json "{}"
                    timeout = System.TimeSpan.FromSeconds 10.
                    decodeResponse = RabbitMqClient.RPC.decodeUtf8Body (fun body -> Error $"Invalid JSON: %s{body}")
                }

            Assert.Equal (
                Error (
                    RabbitMqClient.RPC.ResponseDecodeFailed {
                        RabbitMqClient.RPC.ResponseDecodeFailedError.clientName = "TestRpcClient"
                        toQueue = requestQueueName
                        reason = "Invalid JSON: not json"
                    }
                ),
                result
            )
        finally
            managementApiClient.deleteQueue requestQueueName |> Async.RunSynchronously
    }

[<Fact>]
let ``Request decoder can read the reply headers`` () =
    let requestQueueName = Helpers.uniqueName "rpc-reply-headers-requests"

    async {
        try
            use! connection =
                Helpers.connectionConfig (Helpers.uniqueName "rpc-reply-headers")
                |> RabbitMqClient.Connection.init Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance

            do!
                connection
                |> startResponder requestQueueName {
                    headers = [ "x-error", "Not found" ]
                    body = RabbitMqClient.Consumer.Json "{}"
                }

            let! rpcClient = RabbitMqClient.RPC.init "TestRpcClient" connection

            let! result =
                rpcClient
                |> RabbitMqClient.RPC.request {
                    queue = requestQueueName
                    headers = []
                    body = RabbitMqClient.RPC.Json "{}"
                    timeout = System.TimeSpan.FromSeconds 10.
                    decodeResponse =
                        RabbitMqClient.RPC.DecodeWithHeaders (fun headers _ -> Ok (Map.tryFind "x-error" headers))
                }

            Assert.Equal (Ok (Some (RabbitMqClient.HeaderValue.String "Not found")), result)
        finally
            managementApiClient.deleteQueue requestQueueName |> Async.RunSynchronously
    }

[<Fact>]
let ``Running a request Async twice sends two requests`` () =
    let requestQueueName = Helpers.uniqueName "rpc-run-twice-requests"
    let mutable receivedRequests = 0

    async {
        try
            use! connection =
                Helpers.connectionConfig (Helpers.uniqueName "rpc-run-twice")
                |> RabbitMqClient.Connection.init Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance

            do!
                connection
                |> RabbitMqClient.Consumer.init {
                    queueName = requestQueueName
                    bindings = []
                    messageTimeToLive = None
                    prefetchCount = 1us
                    queueType = RabbitMqClient.Consumer.Quorum
                    onMessageReceived =
                        fun message ->
                            async {
                                let requestNumber = System.Threading.Interlocked.Increment &receivedRequests

                                let! _ =
                                    message
                                    |> RabbitMqClient.Consumer.reply {
                                        headers = []
                                        body = RabbitMqClient.Consumer.Json $"%d{requestNumber}"
                                    }

                                do! RabbitMqClient.Consumer.ack message
                            }
                }
                |> Async.Ignore

            let! rpcClient = RabbitMqClient.RPC.init "TestRpcClient" connection

            let request =
                rpcClient
                |> RabbitMqClient.RPC.request {
                    queue = requestQueueName
                    headers = []
                    body = RabbitMqClient.RPC.Json "{}"
                    timeout = System.TimeSpan.FromSeconds 10.
                    decodeResponse = RabbitMqClient.RPC.decodeUtf8Body Ok
                }

            let! first = request
            let! second = request

            Assert.Equal<Result<string, RabbitMqClient.RPC.RequestError>> ([ Ok "1"; Ok "2" ], [ first; second ])
        finally
            managementApiClient.deleteQueue requestQueueName |> Async.RunSynchronously
    }
