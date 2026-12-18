// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Text.Json;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Providers.Streams.Common;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamFailureHandler"/>: a failed delivery is retried by JetStream, and goes to the
/// dead-letter stream after the last delivery. Uses the receivers of a <see cref="NatsQueueAdapterReceiverFactory"/>,
/// with a fake JetStream consumer, a fake JetStream publisher, and a fake clock.
/// </summary>
public sealed class NatsStreamFailureHandlerTests : IDisposable
{
    private const string ProviderName = "nats";
    private const string Organization = "org-01";
    private const string AggregateId = "order-12345";
    private const string Subject = "events.6.org-01.sales.order.placed.v1.order-12345";

    private static readonly StreamId PlacedStream = StreamId.Create("sales.order.placed.v1", "org-01/order-12345");
    private static readonly GuidId SubscriptionId = GuidId.GetGuidId(new Guid("6f1e2d3c-4b5a-4978-8a6b-5c4d3e2f1a0b"));
    private static readonly TimeSpan InitializeTimeout = TimeSpan.FromSeconds(5);

    private readonly FakeNatsJetStreamConsumerClient _client = new();
    private readonly FakeNatsJetStreamPublisher _publisher = new()
    {
        Ack = index => new("EVENTS_DLQ", (ulong)index + 1, Duplicate: false),
    };

    private readonly NatsPartitionQueueMapper _queueMapper = new(ProviderName, NatsStreamOptions.DefaultPartitionCount);
    private readonly FakeTimeProvider _timeProvider = new();
    private readonly FakeLogger<NatsQueueAdapterReceiver> _logger = new();
    private readonly NatsCloudEventFormatter _formatter = new();
    private readonly FakeLoggerFactory _loggerFactory = new();
    private readonly FakeMeterFactory _meterFactory = new();

    private FakeNatsPartitionConsumer Consumer => _client.Consumer;

    private QueueId Queue => _queueMapper.GetAllQueues().ElementAt(6);

    /// <summary>
    /// Disposes the fake logger factory and the fake meter factory.
    /// </summary>
    public void Dispose()
    {
        _loggerFactory.Dispose();
        _meterFactory.Dispose();
    }

    /// <summary>
    /// A delivery that fails before <see cref="NatsStreamOptions.MaxDeliver"/> goes neither to the dead-letter
    /// stream nor is acked, also when Orleans reports it delivered afterwards: JetStream delivers it again after its
    /// back-off.
    /// </summary>
    /// <param name="numDelivered">The delivery count.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(1UL)]
    [InlineData(5UL)]
    public async Task DeliveryFailureBelowMaxDeliverNeitherDeadLettersNorAcks(ulong numDelivered)
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(receiver, Message(41, numDelivered, acknowledger));

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Empty(_publisher.Published);
        Assert.Equal(0, acknowledger.Acks);
        Assert.Equal(0, acknowledger.Terms);
    }

    /// <summary>
    /// A delivery that fails at <see cref="NatsStreamOptions.MaxDeliver"/> is published to the dead-letter stream,
    /// with its body, its headers, and all the reason headers, and then terminated; it's never acked.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveryFailureAtMaxDeliverPublishesReasonHeadersThenTerms()
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6, ConsumerPrefix = "domain-server" });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        var calls = new List<string>();
        _publisher.CallLog = calls;
        var acknowledger = new FakeNatsMessageAcknowledger { CallLog = calls };
        var message = Message(41, 6, acknowledger);
        var containers = await FetchAsync(receiver, message);

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        var published = Assert.Single(_publisher.Published);
        Assert.Equal("dlq.events." + Subject, published.Subject);
        Assert.Equal(message.Data.ToArray(), published.Data);
        Assert.Equal(message.Headers!["ce-id"].ToString(), published.Headers["ce-id"].ToString());
        Assert.Equal("delivery-failed", published.Headers["escendit-dlq-reason"].ToString());
        Assert.Equal("domain-server-6", published.Headers["escendit-dlq-consumer"].ToString());
        Assert.Equal("6", published.Headers["escendit-dlq-delivered"].ToString());
        Assert.Equal("41", published.Headers["escendit-dlq-stream-seq"].ToString());
        Assert.Equal(["publish", "term"], calls);
        Assert.Equal(0, acknowledger.Acks);
    }

    /// <summary>
    /// A delivery that fails at <see cref="NatsStreamOptions.MaxDeliver"/> isn't terminated when the dead-letter
    /// publish throws: the message stays in the event stream, and JetStream delivers it again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveryFailureAtMaxDeliverDoesNotTermWhenDeadLetterPublishThrows()
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        _publisher.Exception = new NatsException("no responders");
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(receiver, Message(41, 6, acknowledger));

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Equal(0, acknowledger.Terms);
        Assert.Equal(0, acknowledger.Acks);
    }

    /// <summary>
    /// A delivery that fails at <see cref="NatsStreamOptions.MaxDeliver"/> isn't terminated when the dead-letter
    /// stream rejects the message, or another stream stores it.
    /// </summary>
    /// <param name="stream">The stream of the acknowledgement.</param>
    /// <param name="errorCode">The error code of the acknowledgement.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData("EVENTS_DLQ", 10077)]
    [InlineData("EVENTS", null)]
    public async Task DeliveryFailureAtMaxDeliverDoesNotTermWhenDeadLetterIsRejected(string stream, int? errorCode)
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        _publisher.Ack = _ => new(stream, 1, Duplicate: false, errorCode, "rejected");
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(receiver, Message(41, 6, acknowledger));

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));

        Assert.Single(_publisher.Published);
        Assert.Equal(0, acknowledger.Terms);
    }

    /// <summary>
    /// A failed delivery gets no more in-progress acks, so JetStream delivers it again after its ack wait.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveryFailureStopsInProgressAcks()
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { BackOff = [], AckWait = TimeSpan.FromSeconds(60) });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(receiver, Message(41, 1, acknowledger));

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));
        _timeProvider.Advance(TimeSpan.FromSeconds(30));
        await FetchAsync(receiver);

        Assert.Equal(0, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// Orleans reports a failure once per failing subscription: a delivery goes to the dead-letter stream once.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task SecondDeliveryFailureOfSameDeliveryIsIgnored()
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(receiver, Message(41, 6, acknowledger));
        var handler = CreateHandler(receivers);

        await handler.OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));
        await handler.OnDeliveryFailure(GuidId.GetNewGuidId(), ProviderName, PlacedStream, Token(containers));

        Assert.Single(_publisher.Published);
        Assert.Equal(1, acknowledger.Terms);
    }

    /// <summary>
    /// A failure without a token, with a token of another provider, or with a token the receiver doesn't hold
    /// changes nothing: the pending delivery is still acked when Orleans reports it delivered.
    /// </summary>
    /// <param name="kind">Which token the failure has.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData("null")]
    [InlineData("foreign")]
    [InlineData("unknown")]
    [InlineData("older")]
    public async Task DeliveryFailureOfUnknownTokenIsIgnored(string kind)
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(receiver, Message(41, 6, acknowledger));
        StreamSequenceToken? token = kind switch
        {
            "null" => null,
            "foreign" => new EventSequenceTokenV2(41),
            "unknown" => new NatsStreamSequenceToken(99, 99, 0),
            "older" => new NatsStreamSequenceToken(41, 41, 1),
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Unknown token kind."),
        };

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, token);
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Empty(_publisher.Published);
        Assert.Equal(1, acknowledger.Acks);
    }

    /// <summary>
    /// A failure reported after the receiver of the queue shut down changes nothing: the receiver forgot its pending
    /// deliveries, and JetStream delivers them again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveryFailureAfterShutdownIsIgnored()
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        var receiver = await CreateInitializedReceiverAsync(receivers);
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(receiver, Message(41, 6, acknowledger));
        await receiver.Shutdown(InitializeTimeout, TestContext.Current.CancellationToken);

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));

        Assert.Empty(_publisher.Published);
        Assert.Equal(0, acknowledger.Terms);
    }

    /// <summary>
    /// A failure on a queue that has no receiver yet changes nothing.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveryFailureWithoutReceiverIsIgnored()
    {
        var receivers = CreateReceiverFactory();

        await CreateHandler(receivers).OnDeliveryFailure(
            SubscriptionId,
            ProviderName,
            PlacedStream,
            new NatsStreamSequenceToken(41, 41, 0));

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// A failure goes to the current receiver of the queue: the one created last, after an earlier one shut down.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveryFailureGoesToTheCurrentReceiverOfTheQueue()
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        var earlier = await CreateInitializedReceiverAsync(receivers);
        await earlier.Shutdown(InitializeTimeout, TestContext.Current.CancellationToken);
        using var current = await CreateInitializedReceiverAsync(receivers);
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(current, Message(41, 6, acknowledger));

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));

        Assert.Single(_publisher.Published);
        Assert.Equal(1, acknowledger.Terms);
    }

    /// <summary>
    /// A failed delivery doesn't fault the subscription: the consumer keeps receiving the later events, and the
    /// failed one is retried by JetStream.
    /// </summary>
    [Fact]
    public void ShouldFaultSubscriptionOnErrorIsFalse()
    {
        Assert.False(CreateHandler(CreateReceiverFactory()).ShouldFaultSubsriptionOnError);
    }

    /// <summary>
    /// A subscription failure (not a delivery failure) changes no message.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task SubscriptionFailureChangesNoMessage()
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        var acknowledger = new FakeNatsMessageAcknowledger();
        var containers = await FetchAsync(receiver, Message(41, 6, acknowledger));

        await CreateHandler(receivers).OnSubscriptionFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Empty(_publisher.Published);
        Assert.Equal(1, acknowledger.Acks);
    }

    /// <summary>
    /// A failed delivery left for JetStream to deliver again is logged with its stream sequence and its delivery
    /// count, but not with the data, the subject, or the organization.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveryFailureIsLoggedWithoutPayload()
    {
        var receivers = CreateReceiverFactory(new NatsStreamOptions { MaxDeliver = 6 });
        using var receiver = await CreateInitializedReceiverAsync(receivers);
        var containers = await FetchAsync(receiver, Message(41, 2, new FakeNatsMessageAcknowledger()));

        await CreateHandler(receivers).OnDeliveryFailure(SubscriptionId, ProviderName, PlacedStream, Token(containers));

        var entry = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(15, entry.EventId.Id);
        Assert.Equal(41UL, entry.Properties["StreamSequence"]);
        Assert.Equal(2UL, entry.Properties["NumDelivered"]);
        entry.AssertNotLogged(Subject, Organization, AggregateId, "orderId");
    }

    private static NatsStreamSequenceToken Token(IList<IBatchContainer> containers) =>
        Assert.IsType<NatsBatchContainer>(Assert.Single(containers)).SequenceToken;

    private static CloudEvent CreateEvent(ulong sequence)
    {
        var cloudEvent = new CloudEvent(CloudEventAttributes.KnownExtensions)
        {
            Id = $"evt-{sequence}",
            Source = new Uri("urn:escendit:sales"),
            Type = "com.escendit.sales.order.placed.v1",
            Time = new DateTimeOffset(2026, 12, 18, 10, 15, 30, TimeSpan.Zero),
            DataContentType = "application/json",
            Subject = AggregateId,
            Data = JsonDocument.Parse("{\"orderId\":\"order-12345\"}").RootElement,
        };
        cloudEvent[CloudEventAttributes.PartitionKey] = "org-01/sales/order/order-12345";
        cloudEvent[CloudEventAttributes.Organization] = Organization;
        return cloudEvent;
    }

    private NatsStreamFailureHandler CreateHandler(NatsQueueAdapterReceiverFactory receivers) =>
        new(Queue, receivers);

    private async Task<IList<IBatchContainer>> FetchAsync(
        NatsQueueAdapterReceiver receiver,
        params NatsReceivedMessage[] messages)
    {
        if (messages.Length > 0)
        {
            Consumer.Enqueue(messages);
        }

        return await receiver.GetQueueMessagesAsync(
            QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG,
            TestContext.Current.CancellationToken);
    }

    private NatsReceivedMessage Message(ulong sequence, ulong numDelivered, FakeNatsMessageAcknowledger acknowledger)
    {
        var encoded = _formatter.Encode(CreateEvent(sequence));
        return new(Subject, encoded.Headers, encoded.Data, sequence, numDelivered, acknowledger);
    }

    private NatsQueueAdapterReceiverFactory CreateReceiverFactory(NatsStreamOptions? options = null)
    {
        options ??= new NatsStreamOptions();
        return new(
            new NatsStreamProviderContext(
                ProviderName,
                options,
                new FakeCloudEventStreamIdMapper(),
                _formatter,
                _timeProvider,
                _loggerFactory.Add(_logger),
                _meterFactory.CreateMetrics(ProviderName, options.StreamName)),
            _queueMapper,
            _client,
            _publisher);
    }

    private async Task<NatsQueueAdapterReceiver> CreateInitializedReceiverAsync(NatsQueueAdapterReceiverFactory receivers)
    {
        var receiver = receivers.Create(Queue);
        try
        {
            await receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken);
            return receiver;
        }
        catch
        {
            receiver.Dispose();
            throw;
        }
    }
}
