module Insurello.RabbitMqClient.Tests.RpcTest

open Insurello.RabbitMqClient
open Xunit

let private managementApiClient =
    ManagementApiClient.init Helpers.managementPort Helpers.nodeEndpoints

let private startResponder
    (requestQueueName: string)
    (replyBody: string)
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
                    let! _ =
                        message
                        |> RabbitMqClient.Consumer.reply {
                            headers = []
                            body = RabbitMqClient.Consumer.Json replyBody
                        }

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

            do! connection |> startResponder requestQueueName """{"answer":42}"""

            let! rpcClient = RabbitMqClient.RPC.init "TestRpcClient" connection

            let! result =
                rpcClient
                |> RabbitMqClient.RPC.request {
                    queue = requestQueueName
                    headers = []
                    body = RabbitMqClient.RPC.Json "{}"
                    timeout = System.TimeSpan.FromSeconds 10.
                    decode = RabbitMqClient.RPC.decodeUtf8Body (fun body -> Ok $"decoded %s{body}")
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

            do! connection |> startResponder requestQueueName "not json"

            let! rpcClient = RabbitMqClient.RPC.init "TestRpcClient" connection

            let! result =
                rpcClient
                |> RabbitMqClient.RPC.request {
                    queue = requestQueueName
                    headers = []
                    body = RabbitMqClient.RPC.Json "{}"
                    timeout = System.TimeSpan.FromSeconds 10.
                    decode = RabbitMqClient.RPC.decodeUtf8Body (fun body -> Error $"Invalid JSON: %s{body}")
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
