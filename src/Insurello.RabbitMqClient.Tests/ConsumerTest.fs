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

            match (RabbitMqClient.Consumer.messageHeaders (Seq.head receivedMessages)).TryGetValue "some-header" with
            | true, (:? (byte[]) as bytes) -> Assert.Equal ("some value", System.Text.Encoding.UTF8.GetString bytes)

            | _, other -> Assert.Fail $"Expected some-header as bytes, got %A{other}"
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
