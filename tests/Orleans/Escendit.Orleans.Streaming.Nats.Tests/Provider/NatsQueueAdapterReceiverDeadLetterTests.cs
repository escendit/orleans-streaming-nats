// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Text;
using System.Text.Json;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Providers.Streams.Common;
using global::Orleans.Streams;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for the dead-letter path of <see cref="NatsQueueAdapterReceiver"/>: the retries of failed messages, and
/// their move to the dead-letter stream, with a fake JetStream consumer, a fake JetStream publisher, and a fake
/// clock.
/// </summary>
public sealed class NatsQueueAdapterReceiverDeadLetterTests : IDisposable
{
    private const string ProviderName = "nats";
    private const int Partition = 6;
    private const string Organization = "org-01";
    private const string AggregateId = "order-12345";
    private const string PlacedType = "com.escendit.sales.order.placed.v1";
    private const string OtherType = "com.other.sales.order.placed.v1";
    private const string Subject = "events.6.org-01.sales.order.placed.v1.order-12345";
    private const string SecretData = "{\"secret\":\"card-4111\"}";

    private static readonly TimeSpan InitializeTimeout = TimeSpan.FromSeconds(5);

    private readonly FakeNatsJetStreamConsumerClient _client = new();
    private readonly FakeNatsJetStreamPublisher _publisher = new()
    {
        Ack = index => new("EVENTS_DLQ", (ulong)index + 1, Duplicate: false),
    };

    private readonly FakeTimeProvider _timeProvider = new();
    private readonly FakeLogger<NatsQueueAdapterReceiver> _logger = new();
    private readonly NatsCloudEventFormatter _formatter = new();
    private readonly FakeCloudEventStreamIdMapper _streamIdMapper = new();
    private readonly FakeLoggerFactory _loggerFactory = new();
    private readonly FakeMeterFactory _meterFactory = new();

    private FakeNatsPartitionConsumer Consumer => _client.Consumer;

    /// <summary>
    /// Disposes the fake logger factory and the fake meter factory.
    /// </summary>
    public void Dispose()
    {
        _loggerFactory.Dispose();
        _meterFactory.Dispose();
    }

    /// <summary>
    /// A message at its last delivery (<see cref="NatsStreamOptions.MaxDeliver"/>) is still delivered to Orleans.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task MessageAtMaxDeliverIsDelivered()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { MaxDeliver = 6 });
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 6));

        var containers = await FetchAsync(receiver);

        Assert.Equal(41UL, Tokens(containers).Single().StreamSequence);
        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// A message delivered more often than <see cref="NatsStreamOptions.MaxDeliver"/> (its dead-letter publish failed
    /// before, or its last delivery was interrupted) isn't delivered to Orleans: it's published to the dead-letter
    /// stream with reason <c>delivery-failed</c>, and then terminated.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task MessageBeyondMaxDeliverIsDeadLetteredWithoutDelivery()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { MaxDeliver = 6 });
        var calls = new List<string>();
        _publisher.CallLog = calls;
        var acknowledger = new FakeNatsMessageAcknowledger { CallLog = calls };
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 7, acknowledger: acknowledger), BinaryMessage(42));

        var containers = await FetchAsync(receiver);
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Equal(42UL, Tokens(containers).Single().StreamSequence);
        var published = Assert.Single(_publisher.Published);
        Assert.Equal("dlq.events." + Subject, published.Subject);
        Assert.Equal("delivery-failed", published.Headers["escendit-dlq-reason"].ToString());
        Assert.Equal("6", published.Headers["escendit-dlq-consumer"].ToString());
        Assert.Equal("7", published.Headers["escendit-dlq-delivered"].ToString());
        Assert.Equal("41", published.Headers["escendit-dlq-stream-seq"].ToString());
        Assert.Equal(["publish", "term"], calls);
        Assert.Equal(0, acknowledger.Acks);
    }

    /// <summary>
    /// A message whose dead-letter publish fails isn't terminated, so JetStream delivers it again. The error names
    /// the stream sequence, but not the data, the subject, or the organization.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task MessageBeyondMaxDeliverIsNotTermedWhenDeadLetterFails()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { MaxDeliver = 6 });
        var failure = new NatsException("no responders");
        _publisher.Exception = failure;
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 7, acknowledger: acknowledger));

        var containers = await FetchAsync(receiver);

        Assert.Empty(containers);
        Assert.Equal(0, acknowledger.Terms);
        Assert.Equal(0, acknowledger.Acks);
        var entry = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Error);
        Assert.Same(failure, entry.Exception);
        Assert.Equal(41UL, entry.Properties["StreamSequence"]);
        entry.AssertNotLogged(Subject, Organization, AggregateId);
    }

    /// <summary>
    /// A dead-lettered message is never kept pending: it gets no in-progress ack.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeadLetteredMessageGetsNoInProgressAck()
    {
        using var receiver = await CreateInitializedReceiverAsync(NoBackOff(TimeSpan.FromSeconds(60)));
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 7, acknowledger: acknowledger));

        await FetchAsync(receiver);
        _timeProvider.Advance(TimeSpan.FromSeconds(30));
        await FetchAsync(receiver);

        Assert.Equal(0, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// A dead-lettered message is logged with its reason, its delivery count, and its stream sequence, and counted
    /// with its reason; neither names the data, the subject, or the organization.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeadLetteredMessageIsLoggedAndCountedWithoutPayload()
    {
        using var metrics = new MetricRecorder(_meterFactory);
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { MaxDeliver = 6 });
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 7));

        await FetchAsync(receiver);

        var entry = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(41UL, entry.Properties["StreamSequence"]);
        Assert.Equal(7UL, entry.Properties["NumDelivered"]);
        Assert.Equal("delivery-failed", entry.Properties["Reason"]);
        entry.AssertNotLogged(Subject, Organization, AggregateId);
        var measurement = Assert.Single(metrics.Get("escendit.streaming.nats.dead_lettered"));
        Assert.Equal("delivery-failed", measurement.Tags["escendit.streaming.nats.reason"]);
        Assert.Equal("6", measurement.Tags["messaging.consumer.group.name"]);
    }

    /// <summary>
    /// A failed term is logged: the message is stored in the dead-letter stream, and JetStream delivers it again, so
    /// it's dead-lettered again, and the dead-letter stream drops the duplicate.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task TermFailureIsLogged()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { MaxDeliver = 6 });
        var failure = new NatsException("connection lost");
        var acknowledger = new FakeNatsMessageAcknowledger { TermException = failure };
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 7, acknowledger: acknowledger));

        await FetchAsync(receiver);

        Assert.Equal(1, acknowledger.Terms);
        Assert.Contains(_logger.Entries, entry => ReferenceEquals(entry.Exception, failure)
            && Equals(entry.Properties["StreamSequence"], 41UL));
    }

    /// <summary>
    /// A message that can't be decoded never reaches Orleans: at its first delivery, it's published to the dead-letter
    /// stream with its body, its headers, and reason <c>decode-failed</c>, and then terminated.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UndecodableMessageIsDeadLetteredAndTermed()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var calls = new List<string>();
        _publisher.CallLog = calls;
        var acknowledger = new FakeNatsMessageAcknowledger { CallLog = calls };
        Consumer.Enqueue(UndecodableMessage(41, acknowledger), BinaryMessage(42));

        var containers = await FetchAsync(receiver);

        Assert.Equal(42UL, Tokens(containers).Single().StreamSequence);
        var published = Assert.Single(_publisher.Published);
        Assert.Equal("dlq.events." + Subject, published.Subject);
        Assert.Equal(SecretData, Encoding.UTF8.GetString(published.Data));
        Assert.Equal("application/json", published.Headers["Content-Type"].ToString());
        Assert.Equal("decode-failed", published.Headers["escendit-dlq-reason"].ToString());
        Assert.Equal("1", published.Headers["escendit-dlq-delivered"].ToString());
        Assert.Equal(["publish", "term"], calls);
        Assert.Equal(0, acknowledger.Acks);
    }

    /// <summary>
    /// A message that can't be decoded and whose dead-letter publish fails isn't terminated, so JetStream delivers it
    /// again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UndecodableMessageIsNotTermedWhenDeadLetterFails()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        _publisher.Exception = new NatsException("no responders");
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(UndecodableMessage(41, acknowledger));

        var containers = await FetchAsync(receiver);

        Assert.Empty(containers);
        Assert.Equal(0, acknowledger.Terms);
        Assert.Equal(0, acknowledger.Acks);
    }

    /// <summary>
    /// A CloudEvent the stream ID mapper rejects before its last delivery is left unacked, so JetStream delivers it
    /// again after its back-off: the mapper may accept it then.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UnmappableMessageBelowMaxDeliverIsLeftUnacked()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { MaxDeliver = 6 });
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 5, type: OtherType, acknowledger: acknowledger));

        var containers = await FetchAsync(receiver);

        Assert.Empty(containers);
        Assert.Empty(_publisher.Published);
        Assert.Equal(0, acknowledger.Terms);
        Assert.Equal(0, acknowledger.Acks);
    }

    /// <summary>
    /// A CloudEvent the stream ID mapper rejects at its last delivery is published to the dead-letter stream with
    /// reason <c>mapping-failed</c>, and then terminated.
    /// </summary>
    /// <param name="numDelivered">The delivery count.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(6UL)]
    [InlineData(7UL)]
    public async Task UnmappableMessageAtMaxDeliverIsDeadLettered(ulong numDelivered)
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { MaxDeliver = 6 });
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(41, numDelivered, type: OtherType, acknowledger: acknowledger));

        var containers = await FetchAsync(receiver);

        Assert.Empty(containers);
        var published = Assert.Single(_publisher.Published);
        Assert.Equal("mapping-failed", published.Headers["escendit-dlq-reason"].ToString());
        Assert.Equal(1, acknowledger.Terms);
    }

    /// <summary>
    /// When a message is delivered again beyond <see cref="NatsStreamOptions.MaxDeliver"/> while its last delivery is
    /// still pending in Orleans, the dead-lettered message forgets that earlier delivery: a failure Orleans reports
    /// for it later doesn't dead-letter the message a second time, and it gets no more in-progress acks.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeadLetteredMessageForgetsItsEarlierPendingDelivery()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions
        {
            MaxDeliver = 6,
            BackOff = [],
            AckWait = TimeSpan.FromSeconds(60),
        });
        var earlier = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 6, acknowledger: earlier));
        var earlierToken = Tokens(await FetchAsync(receiver)).Single();
        Consumer.Enqueue(BinaryMessage(41, numDelivered: 7));
        await FetchAsync(receiver);

        await receiver.OnDeliveryFailureAsync(earlierToken, TestContext.Current.CancellationToken);
        _timeProvider.Advance(TimeSpan.FromSeconds(30));
        await FetchAsync(receiver);

        Assert.Single(_publisher.Published);
        Assert.Equal(0, earlier.InProgressAcks);
    }

    private static NatsStreamOptions NoBackOff(TimeSpan ackWait) => new() { BackOff = [], AckWait = ackWait };

    private static CloudEvent CreateEvent(ulong sequence, string type = PlacedType)
    {
        var cloudEvent = new CloudEvent(CloudEventAttributes.KnownExtensions)
        {
            Id = $"evt-{sequence}",
            Source = new Uri("urn:escendit:sales"),
            Type = type,
            Time = new DateTimeOffset(2026, 12, 18, 10, 15, 30, TimeSpan.Zero),
            DataContentType = "application/json",
            Subject = AggregateId,
            Data = JsonDocument.Parse("{\"orderId\":\"order-12345\"}").RootElement,
        };
        cloudEvent[CloudEventAttributes.PartitionKey] = "org-01/sales/order/order-12345";
        cloudEvent[CloudEventAttributes.Organization] = Organization;
        return cloudEvent;
    }

    private static NatsReceivedMessage UndecodableMessage(ulong sequence, FakeNatsMessageAcknowledger acknowledger) =>
        new(
            Subject,
            new NatsHeaders { ["Content-Type"] = "application/json" },
            Encoding.UTF8.GetBytes(SecretData),
            sequence,
            1,
            acknowledger);

    private static NatsStreamSequenceToken[] Tokens(IList<IBatchContainer> containers) =>
        [.. containers.Select(container => Assert.IsType<NatsBatchContainer>(container).SequenceToken)];

    private static Task<IList<IBatchContainer>> FetchAsync(NatsQueueAdapterReceiver receiver) =>
        receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, TestContext.Current.CancellationToken);

    private NatsReceivedMessage BinaryMessage(
        ulong sequence,
        ulong numDelivered = 1,
        string type = PlacedType,
        FakeNatsMessageAcknowledger? acknowledger = null)
    {
        var encoded = _formatter.Encode(CreateEvent(sequence, type));
        return new(
            Subject,
            encoded.Headers,
            encoded.Data,
            sequence,
            numDelivered,
            acknowledger ?? new FakeNatsMessageAcknowledger());
    }

    private async Task<NatsQueueAdapterReceiver> CreateInitializedReceiverAsync(NatsStreamOptions? options = null)
    {
        options ??= new NatsStreamOptions();
        var receiver = new NatsQueueAdapterReceiver(
            new NatsStreamProviderContext(
                ProviderName,
                options,
                _streamIdMapper,
                _formatter,
                _timeProvider,
                _loggerFactory.Add(_logger),
                _meterFactory.CreateMetrics(ProviderName, options.StreamName)),
            Partition,
            _client,
            _publisher);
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
