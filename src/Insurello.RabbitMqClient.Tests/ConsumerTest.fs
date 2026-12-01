module Insurello.RabbitMqClient.Tests.ConsumerTest

open Insurello.RabbitMqClient
open System.Threading.Tasks
open Xunit

let private managementApiClient =
    ManagementApiClient.init Helpers.managementPort Helpers.nodeEndpoints

[<Fact>]
let ``Received message headers are readable after the message handler returns`` () =
    let queueName = Helpers.uniqueName "consumer-headers"

    async {
        try
            use! connection =
                Helpers.connectionConfig (Helpers.uniqueName "consumer-headers")
                |> RabbitMqClient.Connection.init Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance

            let receivedMessages =
                System.Collections.Concurrent.ConcurrentQueue<RabbitMqClient.Consumer.ReceivedMessage> ()

            let secondMessageReceived =
                TaskCompletionSource<unit> TaskCreationOptions.RunContinuationsAsynchronously

            let! _ =
                connection
                |> RabbitMqClient.Consumer.init {
                    queueName = queueName
                    bindings = []
                    messageTimeToLive = None
                    prefetchCount = 1us
                    queueType = RabbitMqClient.Consumer.Quorum
                    onMessageReceived =
                        fun message ->
                            async {
                                do! RabbitMqClient.Consumer.ack message
                                receivedMessages.Enqueue message

                                if receivedMessages.Count = 2 then
                                    secondMessageReceived.TrySetResult () |> ignore
                            }
                }

            let! publishClient = RabbitMqClient.Publish.init "TestPublishClient" connection

            for headers in [ [ "some-header", "some value" ]; [] ] do
                let! publishResult =
                    publishClient
                    |> RabbitMqClient.Publish.publish {
                        queue = queueName
                        headers = headers
                        body = RabbitMqClient.Publish.Json "{}"
                        timeout = System.TimeSpan.FromSeconds 5.
                    }

                match publishResult with
                | Ok () -> ()
                | Error error -> Assert.Fail (RabbitMqClient.Publish.publishErrorToString error)

            // A channel runs one message handler at a time, so the first handler has returned once the second message is received.
            do!
                secondMessageReceived.Task.WaitAsync (System.TimeSpan.FromSeconds 10.)
                |> Async.AwaitTask

            Assert.Equal (
                Some (RabbitMqClient.Consumer.HeaderValue.String "some value"),
                RabbitMqClient.Consumer.messageHeaders (Seq.head receivedMessages)
                |> Map.tryFind "some-header"
            )
        finally
            managementApiClient.deleteQueue queueName |> Async.RunSynchronously
    }

[<Fact>]
let ``Received message headers of every AMQP type are converted`` () =
    let queueName = Helpers.uniqueName "consumer-header-types"

    async {
        try
            use! connection =
                Helpers.connectionConfig (Helpers.uniqueName "consumer-header-types")
                |> RabbitMqClient.Connection.init Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance

            let messageReceived =
                TaskCompletionSource<RabbitMqClient.Consumer.ReceivedMessage>
                    TaskCreationOptions.RunContinuationsAsynchronously

            let! _ =
                connection
                |> RabbitMqClient.Consumer.init {
                    queueName = queueName
                    bindings = []
                    messageTimeToLive = None
                    prefetchCount = 1us
                    queueType = RabbitMqClient.Consumer.Quorum
                    onMessageReceived =
                        fun message ->
                            async {
                                do! RabbitMqClient.Consumer.ack message
                                messageReceived.TrySetResult message |> ignore
                            }
                }

            // Our Publish client only sends string headers, so publish with RabbitMQ.Client directly.
            let endpoint = List.head Helpers.nodeEndpoints.endpoints

            use! rawConnection =
                RabbitMQ.Client
                    .ConnectionFactory(
                        HostName = endpoint.host,
                        Port = endpoint.port,
                        UserName = Helpers.nodeEndpoints.username,
                        Password = Helpers.nodeEndpoints.password,
                        VirtualHost = Helpers.nodeEndpoints.vhost
                    )
                    .CreateConnectionAsync ()
                |> Async.AwaitTask

            use! rawChannel = rawConnection.CreateChannelAsync () |> Async.AwaitTask

            let headers =
                dict [
                    "string", box "text"
                    "bytes", box (RabbitMQ.Client.BinaryTableValue [| 1uy; 2uy |])
                    "sbyte", box -8y
                    "byte", box 8uy
                    "int16", box -16s
                    "uint16", box 16us
                    "int32", box -32
                    "uint32", box 32u
                    "int64", box -64L
                    "float32", box 1.5f
                    "float", box 2.5
                    "decimal", box 3.5m
                    "bool", box true
                    "timestamp", box (RabbitMQ.Client.AmqpTimestamp 1796083200L)
                    "list", box (System.Collections.Generic.List<obj> [ box "a"; box 1 ])
                    "map", box (System.Collections.Generic.Dictionary<string, obj> (dict [ "key", box "value" ]))
                    "null", null
                ]

            do!
                rawChannel
                    .BasicPublishAsync(
                        exchange = "",
                        routingKey = queueName,
                        mandatory = false,
                        basicProperties =
                            RabbitMQ.Client.BasicProperties (Headers = System.Collections.Generic.Dictionary headers),
                        body = System.ReadOnlyMemory (System.Text.Encoding.UTF8.GetBytes "{}")
                    )
                    .AsTask ()
                |> Async.AwaitTask

            let! message =
                messageReceived.Task.WaitAsync (System.TimeSpan.FromSeconds 10.)
                |> Async.AwaitTask

            let receivedHeaders = RabbitMqClient.Consumer.messageHeaders message

            Assert.Equal<Map<string, RabbitMqClient.Consumer.HeaderValue>> (
                Map [
                    "string", RabbitMqClient.Consumer.HeaderValue.String "text"
                    "bytes", RabbitMqClient.Consumer.HeaderValue.Bytes [| 1uy; 2uy |]
                    "sbyte", RabbitMqClient.Consumer.HeaderValue.Integer -8L
                    "byte", RabbitMqClient.Consumer.HeaderValue.Integer 8L
                    "int16", RabbitMqClient.Consumer.HeaderValue.Integer -16L
                    "uint16", RabbitMqClient.Consumer.HeaderValue.Integer 16L
                    "int32", RabbitMqClient.Consumer.HeaderValue.Integer -32L
                    "uint32", RabbitMqClient.Consumer.HeaderValue.Integer 32L
                    "int64", RabbitMqClient.Consumer.HeaderValue.Integer -64L
                    "float32", RabbitMqClient.Consumer.HeaderValue.Float 1.5
                    "float", RabbitMqClient.Consumer.HeaderValue.Float 2.5
                    "decimal", RabbitMqClient.Consumer.HeaderValue.Decimal 3.5m
                    "bool", RabbitMqClient.Consumer.HeaderValue.Bool true
                    "timestamp",
                    RabbitMqClient.Consumer.HeaderValue.Timestamp (
                        System.DateTime (2026, 12, 1, 0, 0, 0, System.DateTimeKind.Utc)
                    )
                    "list",
                    RabbitMqClient.Consumer.HeaderValue.List [
                        RabbitMqClient.Consumer.HeaderValue.String "a"
                        RabbitMqClient.Consumer.HeaderValue.Integer 1L
                    ]
                    "map",
                    RabbitMqClient.Consumer.HeaderValue.Map (
                        Map [ "key", RabbitMqClient.Consumer.HeaderValue.String "value" ]
                    )
                    "null", RabbitMqClient.Consumer.HeaderValue.Null
                ],
                receivedHeaders
            )

            // `DateTime` equality ignores Kind.
            match Map.tryFind "timestamp" receivedHeaders with
            | Some (RabbitMqClient.Consumer.HeaderValue.Timestamp timestamp) ->
                Assert.Equal (System.DateTimeKind.Utc, timestamp.Kind)

            | other -> Assert.Fail $"Expected a timestamp, got %A{other}"
        finally
            managementApiClient.deleteQueue queueName |> Async.RunSynchronously
    }

[<Fact>]
let ``Deleting the consumed queue reports an unexpected consumer unregistered`` () =
    let queueName = Helpers.uniqueName "consumer-queue-deleted"

    async {
        try
            let unexpectedEvent =
                TaskCompletionSource<RabbitMqClient.UnexpectedEvent> TaskCreationOptions.RunContinuationsAsynchronously

            use! connection =
                {
                    Helpers.connectionConfig (Helpers.uniqueName "consumer-queue-deleted") with
                        onUnexpectedEvent = fun event -> async { unexpectedEvent.TrySetResult event |> ignore }
                }
                |> RabbitMqClient.Connection.init Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance

            let! _ =
                connection
                |> RabbitMqClient.Consumer.init {
                    queueName = queueName
                    bindings = []
                    messageTimeToLive = None
                    prefetchCount = 1us
                    queueType = RabbitMqClient.Consumer.Quorum
                    onMessageReceived = RabbitMqClient.Consumer.ack
                }

            do! managementApiClient.deleteQueue queueName

            match!
                unexpectedEvent.Task.WaitAsync (System.TimeSpan.FromSeconds 10.)
                |> Async.AwaitTask
            with
            | RabbitMqClient.UnexpectedConsumerUnregistered details -> Assert.Equal (queueName, details.queueName)

            | other -> Assert.Fail $"Expected UnexpectedConsumerUnregistered, got %A{other}"
        finally
            managementApiClient.deleteQueue queueName |> Async.RunSynchronously
    }

[<Fact>]
let ``Acking a message twice reports an unexpected channel closed`` () =
    let queueName = Helpers.uniqueName "consumer-double-ack"

    async {
        try
            let unexpectedEvent =
                TaskCompletionSource<RabbitMqClient.UnexpectedEvent> TaskCreationOptions.RunContinuationsAsynchronously

            use! connection =
                {
                    Helpers.connectionConfig (Helpers.uniqueName "consumer-double-ack") with
                        onUnexpectedEvent = fun event -> async { unexpectedEvent.TrySetResult event |> ignore }
                }
                |> RabbitMqClient.Connection.init Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance

            let! _ =
                connection
                |> RabbitMqClient.Consumer.init {
                    queueName = queueName
                    bindings = []
                    messageTimeToLive = None
                    prefetchCount = 1us
                    queueType = RabbitMqClient.Consumer.Quorum
                    onMessageReceived =
                        fun message ->
                            async {
                                do! RabbitMqClient.Consumer.ack message
                                do! RabbitMqClient.Consumer.ack message
                            }
                }

            let! publishClient = RabbitMqClient.Publish.init "TestPublishClient" connection

            let! publishResult =
                publishClient
                |> RabbitMqClient.Publish.publish {
                    queue = queueName
                    headers = []
                    body = RabbitMqClient.Publish.Json "{}"
                    timeout = System.TimeSpan.FromSeconds 5.
                }

            match publishResult with
            | Ok () -> ()
            | Error error -> Assert.Fail (RabbitMqClient.Publish.publishErrorToString error)

            match!
                unexpectedEvent.Task.WaitAsync (System.TimeSpan.FromSeconds 10.)
                |> Async.AwaitTask
            with
            // 406 PRECONDITION_FAILED, unknown delivery tag.
            | RabbitMqClient.UnexpectedChannelClosed details -> Assert.Equal (406, details.replyCode)

            | other -> Assert.Fail $"Expected UnexpectedChannelClosed, got %A{other}"
        finally
            managementApiClient.deleteQueue queueName |> Async.RunSynchronously
    }
