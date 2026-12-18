// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Text;
using System.Text.Json;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.SystemTextJson;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Mapping;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Providers.Streams.Common;
using global::Orleans.Runtime;
using global::Orleans.Serialization;
using global::Orleans.Streams;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream.Models;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsQueueAdapterReceiver"/>, with a fake JetStream consumer and a fake clock.
/// </summary>
public sealed class NatsQueueAdapterReceiverTests : IDisposable
{
    private const string ProviderName = "nats";
    private const int Partition = 6;
    private const string Organization = "org-01";
    private const string AggregateId = "order-12345";
    private const string PlacedType = "com.escendit.sales.order.placed.v1";
    private const string Subject = "events.6.org-01.sales.order.placed.v1.order-12345";
    private const string SecretData = "{\"secret\":\"card-4111\"}";

    private static readonly StreamId PlacedStream = StreamId.Create("sales.order.placed.v1", "org-01/order-12345");
    private static readonly TimeSpan InitializeTimeout = TimeSpan.FromSeconds(5);

    private readonly FakeNatsJetStreamConsumerClient _client = new();
    private readonly FakeTimeProvider _timeProvider = new();
    private readonly FakeLogger<NatsQueueAdapterReceiver> _logger = new();
    private readonly NatsCloudEventFormatter _formatter = new();
    private readonly FakeCloudEventStreamIdMapper _streamIdMapper = new();
    private readonly FakeLoggerFactory _loggerFactory = new();

    private FakeNatsPartitionConsumer Consumer => _client.Consumer;

    /// <summary>
    /// Disposes the fake logger factory.
    /// </summary>
    public void Dispose() => _loggerFactory.Dispose();

    /// <summary>
    /// <see cref="IQueueAdapterReceiver.Initialize(TimeSpan)"/> creates or binds the durable consumer of the
    /// receiver's partition.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InitializeCreatesConsumerWithPartitionConfig()
    {
        using var receiver = CreateReceiver(new NatsStreamOptions { ConsumerPrefix = "domain-server" });

        await receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken);

        var created = Assert.Single(_client.Created);
        Assert.Equal("domain-server-6", created.Config.Name);
        Assert.Equal("events.6.>", created.Config.FilterSubject);
        Assert.Equal(ConsumerConfigAckPolicy.Explicit, created.Config.AckPolicy);
    }

    /// <summary>
    /// The consumer is created on the stream of the options.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InitializeUsesStreamName()
    {
        using var receiver = CreateReceiver(new NatsStreamOptions { StreamName = "ORDERS" });

        await receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken);

        Assert.Equal("ORDERS", Assert.Single(_client.Created).StreamName);
    }

    /// <summary>
    /// A binary-mode message becomes a batch container with the stream of its CloudEvent and a token with its
    /// stream sequence.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task FetchedBinaryMessageBecomesBatchContainerWithStreamIdAndToken()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        Consumer.Enqueue(BinaryMessage(42));

        var containers = await receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, TestContext.Current.CancellationToken);

        var container = Assert.IsType<NatsBatchContainer>(Assert.Single(containers));
        Assert.Equal(PlacedStream, container.StreamId);
        Assert.Equal(new NatsStreamSequenceToken(42, 42, 0), container.SequenceToken);
        Assert.Equal(42UL, container.SequenceToken.StreamSequence);
        Assert.Equal("evt-42", Assert.Single(container.GetEvents<CloudEvent>()).Item1.Id);
    }

    /// <summary>
    /// A structured-mode message becomes a batch container with the stream of its CloudEvent and a token with its
    /// stream sequence.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task FetchedStructuredMessageBecomesBatchContainerWithStreamIdAndToken()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        Consumer.Enqueue(StructuredMessage(43));

        var containers = await receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, TestContext.Current.CancellationToken);

        var container = Assert.IsType<NatsBatchContainer>(Assert.Single(containers));
        Assert.Equal(PlacedStream, container.StreamId);
        Assert.Equal(new NatsStreamSequenceToken(43, 43, 0), container.SequenceToken);
        Assert.Equal("evt-43", Assert.Single(container.GetEvents<CloudEvent>()).Item1.Id);
    }

    /// <summary>
    /// A fetch asks for at most <see cref="NatsStreamOptions.FetchBatchSize"/> messages, and for fewer when Orleans
    /// asks for fewer.
    /// </summary>
    /// <param name="maxCount">The maximum count Orleans asks for.</param>
    /// <param name="expected">The expected maximum count of the fetch.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, 100)]
    [InlineData(5, 5)]
    [InlineData(1000, 100)]
    public async Task FetchRequestsAtMostFetchBatchSize(int maxCount, int expected)
    {
        using var receiver = await CreateInitializedReceiverAsync();

        await receiver.GetQueueMessagesAsync(maxCount, TestContext.Current.CancellationToken);

        Assert.Equal(expected, Assert.Single(Consumer.Fetches));
    }

    /// <summary>
    /// When Orleans asks for no messages, because its cache is full, nothing is fetched.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ZeroMaxCountDoesNotFetch()
    {
        using var receiver = await CreateInitializedReceiverAsync();

        var containers = await receiver.GetQueueMessagesAsync(0, TestContext.Current.CancellationToken);

        Assert.Empty(containers);
        Assert.Empty(Consumer.Fetches);
    }

    /// <summary>
    /// A message in order gets its stream sequence as the watermark, and redelivery index 0.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InOrderMessageTokenHasItsStreamSequenceAsWatermark()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        Consumer.Enqueue(BinaryMessage(5), BinaryMessage(6));

        var tokens = Tokens(await FetchAsync(receiver));

        Assert.Equal([new NatsStreamSequenceToken(5, 5, 0), new NatsStreamSequenceToken(6, 6, 0)], tokens);
    }

    /// <summary>
    /// A redelivered message with an older stream sequence sorts after the newer messages fetched before it.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RedeliveredOlderMessageSortsAfterNewerMessages()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        Consumer.Enqueue(BinaryMessage(10), BinaryMessage(20));
        var newest = Tokens(await FetchAsync(receiver))[^1];
        Consumer.Enqueue(BinaryMessage(15, numDelivered: 2));

        var redelivered = Assert.Single(Tokens(await FetchAsync(receiver)));

        Assert.Equal(new NatsStreamSequenceToken(15, 20, 1), redelivered);
        Assert.True(redelivered.Newer(newest));
    }

    /// <summary>
    /// Redeliveries under one watermark count up, and the count starts again when a new message raises the
    /// watermark.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RedeliveryIndexResetsWhenWatermarkAdvances()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        Consumer.Enqueue(
            BinaryMessage(20),
            BinaryMessage(10, numDelivered: 2),
            BinaryMessage(11, numDelivered: 2),
            BinaryMessage(21),
            BinaryMessage(12, numDelivered: 2));

        var tokens = Tokens(await FetchAsync(receiver));

        Assert.Equal(
            [
                new NatsStreamSequenceToken(20, 20, 0),
                new NatsStreamSequenceToken(10, 20, 1),
                new NatsStreamSequenceToken(11, 20, 2),
                new NatsStreamSequenceToken(21, 21, 0),
                new NatsStreamSequenceToken(12, 21, 1),
            ],
            tokens);
    }

    /// <summary>
    /// The watermark starts at the consumer's last delivered stream sequence, so after a takeover a redelivery sorts
    /// after what the previous receiver delivered.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task WatermarkIsSeededFromConsumerLastDeliveredSequence()
    {
        Consumer.LastDeliveredStreamSequence = 50;
        using var receiver = await CreateInitializedReceiverAsync();
        Consumer.Enqueue(BinaryMessage(30, numDelivered: 2), BinaryMessage(51));

        var tokens = Tokens(await FetchAsync(receiver));

        Assert.Equal([new NatsStreamSequenceToken(30, 50, 1), new NatsStreamSequenceToken(51, 51, 0)], tokens);
    }

    /// <summary>
    /// When a message that is still pending is redelivered, only its latest delivery is acked, when the container of
    /// that delivery is delivered.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RedeliveryOfPendingSequenceAcksLatestDelivery()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var first = new FakeNatsMessageAcknowledger();
        var second = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(10, acknowledger: first));
        var firstContainers = await FetchAsync(receiver);
        Consumer.Enqueue(BinaryMessage(10, numDelivered: 2, acknowledger: second));
        var secondContainers = await FetchAsync(receiver);

        await receiver.MessagesDeliveredAsync(firstContainers, TestContext.Current.CancellationToken);
        var acksAfterFirst = second.Acks;
        await receiver.MessagesDeliveredAsync(secondContainers, TestContext.Current.CancellationToken);

        Assert.Equal(0, acksAfterFirst);
        Assert.Equal(0, first.Acks);
        Assert.Equal(1, second.Acks);
    }

    /// <summary>
    /// A message that can't be decoded isn't put in a batch and isn't acked, so JetStream delivers it again. The
    /// warning names the stream sequence and the failure, but not the data, the subject, or the organization.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UndecodableMessageIsSkippedNotAckedAndLoggedWithoutPayload()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var undecodable = new FakeNatsMessageAcknowledger();
        var headers = new NatsHeaders { ["Content-Type"] = "application/json" };
        Consumer.Enqueue(
            new NatsReceivedMessage(Subject, headers, Encoding.UTF8.GetBytes(SecretData), 41, 1, undecodable),
            BinaryMessage(42));

        var containers = await FetchAsync(receiver);
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Equal(42UL, Tokens(containers).Single().StreamSequence);
        Assert.Equal(0, undecodable.Acks);
        var entry = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(41UL, entry.Properties["StreamSequence"]);
        Assert.Equal(NatsCloudEventDecodeFailureKind.UnknownContentMode, entry.Properties["FailureKind"]);
        AssertNotLogged(entry, "card-4111", Subject, Organization, AggregateId);
    }

    /// <summary>
    /// A CloudEvent that the stream ID mapper rejects isn't put in a batch and isn't acked.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UnmappableMessageIsSkippedNotAcked()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var unmappable = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(41, type: "com.other.sales.order.placed.v1", acknowledger: unmappable));

        var containers = await FetchAsync(receiver);
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Empty(containers);
        Assert.Equal(0, unmappable.Acks);
        var entry = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(41UL, entry.Properties["StreamSequence"]);
        Assert.Equal("evt-41", entry.Properties["CloudEventId"]);
        AssertNotLogged(entry, Subject, Organization, AggregateId);
    }

    /// <summary>
    /// When the stream ID mapper throws an exception outside its contract, the fetch fails, and the messages fetched
    /// before the failing one aren't kept pending: they get no in-progress ack, so JetStream delivers them again after
    /// their ack wait.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task MessagesOfAFailedFetchAreNotKeptPending()
    {
        using var receiver = await CreateInitializedReceiverAsync(NoBackOff(TimeSpan.FromSeconds(60)));
        var first = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: first), BinaryMessage(2));
        _streamIdMapper.ThrowForId = "evt-2";

        await Assert.ThrowsAsync<InvalidOperationException>(() => FetchAsync(receiver));
        _timeProvider.Advance(TimeSpan.FromSeconds(30));
        await FetchAsync(receiver);

        Assert.Equal(0, first.InProgressAcks);
    }

    /// <summary>
    /// The messages Orleans reports as delivered are acked, each once.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveredMessagesAreAcked()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var first = new FakeNatsMessageAcknowledger();
        var second = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: first), BinaryMessage(2, acknowledger: second));
        var containers = await FetchAsync(receiver);

        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Equal(1, first.Acks);
        Assert.Equal(1, second.Acks);
    }

    /// <summary>
    /// A message Orleans hasn't reported as delivered isn't acked.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UndeliveredMessagesAreNotAcked()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var first = new FakeNatsMessageAcknowledger();
        var second = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: first), BinaryMessage(2, acknowledger: second));
        var containers = await FetchAsync(receiver);

        await receiver.MessagesDeliveredAsync([containers[0]], TestContext.Current.CancellationToken);

        Assert.Equal(1, first.Acks);
        Assert.Equal(0, second.Acks);
    }

    /// <summary>
    /// An ack that fails is logged, and the other messages are still acked: the failed one is delivered again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task AckFailureIsLoggedAndOtherMessagesAreStillAcked()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var failing = new FakeNatsMessageAcknowledger { Exception = new NatsException("connection lost") };
        var other = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: failing), BinaryMessage(2, acknowledger: other));
        var containers = await FetchAsync(receiver);

        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Equal(1, other.Acks);
        var entry = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(1UL, entry.Properties["StreamSequence"]);
        Assert.IsType<NatsException>(entry.Exception);
    }

    /// <summary>
    /// A message still pending at half its ack wait gets an in-progress ack, and the next one half an ack wait
    /// later.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InProgressAckIsSentAtHalfTheEffectiveAckWait()
    {
        using var receiver = await CreateInitializedReceiverAsync(NoBackOff(TimeSpan.FromSeconds(60)));
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: acknowledger));
        await FetchAsync(receiver);

        _timeProvider.Advance(TimeSpan.FromSeconds(30));
        await FetchAsync(receiver);
        var afterFirstHalf = acknowledger.InProgressAcks;
        _timeProvider.Advance(TimeSpan.FromSeconds(29));
        await FetchAsync(receiver);
        var beforeSecondHalf = acknowledger.InProgressAcks;
        _timeProvider.Advance(TimeSpan.FromSeconds(1));
        await FetchAsync(receiver);

        Assert.Equal(1, afterFirstHalf);
        Assert.Equal(1, beforeSecondHalf);
        Assert.Equal(2, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// A message isn't sent an in-progress ack before half its ack wait.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InProgressAckIsNotSentBeforeHalfTheAckWait()
    {
        using var receiver = await CreateInitializedReceiverAsync(NoBackOff(TimeSpan.FromSeconds(60)));
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: acknowledger));
        await FetchAsync(receiver);

        _timeProvider.Advance(TimeSpan.FromSeconds(29));
        await FetchAsync(receiver);

        Assert.Equal(0, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// With a back-off, the ack wait of delivery <c>n</c> is back-off entry <c>n - 1</c>, so a redelivered message
    /// waits longer before its in-progress ack.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InProgressAckUsesBackOffEntryForRedelivery()
    {
        var options = new NatsStreamOptions
        {
            BackOff = [TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(30)],
        };
        using var receiver = await CreateInitializedReceiverAsync(options);
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, numDelivered: 2, acknowledger: acknowledger));
        await FetchAsync(receiver);

        _timeProvider.Advance(TimeSpan.FromSeconds(4));
        await FetchAsync(receiver);
        var beforeHalf = acknowledger.InProgressAcks;
        _timeProvider.Advance(TimeSpan.FromSeconds(1));
        await FetchAsync(receiver);

        Assert.Equal(0, beforeHalf);
        Assert.Equal(1, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// A delivery past the end of the back-off uses the last entry.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InProgressAckUsesLastBackOffEntryAfterTheBackOff()
    {
        var options = new NatsStreamOptions { BackOff = [TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(10)] };
        using var receiver = await CreateInitializedReceiverAsync(options);
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, numDelivered: 5, acknowledger: acknowledger));
        await FetchAsync(receiver);

        _timeProvider.Advance(TimeSpan.FromSeconds(5));
        await FetchAsync(receiver);

        Assert.Equal(1, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// An acked message isn't sent in-progress acks any more.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task AckedMessageGetsNoInProgressAck()
    {
        using var receiver = await CreateInitializedReceiverAsync(NoBackOff(TimeSpan.FromSeconds(60)));
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: acknowledger));
        await receiver.MessagesDeliveredAsync(await FetchAsync(receiver), TestContext.Current.CancellationToken);

        _timeProvider.Advance(TimeSpan.FromHours(1));
        await FetchAsync(receiver);

        Assert.Equal(0, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// An in-progress ack that fails is logged, and the fetch still happens.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InProgressAckFailureIsLogged()
    {
        using var receiver = await CreateInitializedReceiverAsync(NoBackOff(TimeSpan.FromSeconds(60)));
        var acknowledger = new FakeNatsMessageAcknowledger { Exception = new NatsException("connection lost") };
        Consumer.Enqueue(BinaryMessage(1, acknowledger: acknowledger));
        await FetchAsync(receiver);
        Consumer.Enqueue(BinaryMessage(2));

        _timeProvider.Advance(TimeSpan.FromSeconds(30));
        var containers = await FetchAsync(receiver);

        Assert.Single(containers);
        var entry = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(1UL, entry.Properties["StreamSequence"]);
        Assert.IsType<NatsException>(entry.Exception);
    }

    /// <summary>
    /// After shutdown, the receiver fetches nothing, and acks nothing: the pending messages are delivered again
    /// after their ack wait.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ShutdownStopsFetchingAndAcksNothing()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: acknowledger));
        var containers = await FetchAsync(receiver);

        await receiver.Shutdown(InitializeTimeout, TestContext.Current.CancellationToken);
        var afterShutdown = await FetchAsync(receiver);
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        Assert.Empty(afterShutdown);
        Assert.Single(Consumer.Fetches);
        Assert.Equal(0, acknowledger.Acks);
        Assert.Equal(0, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// Shutdown cancels a fetch in flight, which then returns no messages. The timeout only guards against a hang if
    /// shutdown doesn't cancel the fetch; the test waits for the fetch to complete, not for time to pass.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = 30_000)]
    public async Task ShutdownCancelsInFlightFetch()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        Consumer.BlockNextFetch = true;
        var fetch = receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, TestContext.Current.CancellationToken);
        var fetchStarted = Consumer.BlockedFetchStarted;
        var completedBeforeShutdown = fetch.IsCompleted;

        await receiver.Shutdown(InitializeTimeout, TestContext.Current.CancellationToken);
        var containers = await fetch.WaitAsync(TestContext.Current.CancellationToken);

        Assert.True(fetchStarted, "The fetch didn't start.");
        Assert.False(completedBeforeShutdown, "The fetch didn't wait.");
        Assert.Empty(containers);
    }

    /// <summary>
    /// Shutdown cancels a consumer bind in flight on a fetch after a failed initialize, and the fetch then returns no
    /// messages. The timeout only guards against a hang; the test waits for the fetch to complete, not for time to
    /// pass.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = 30_000)]
    public async Task ShutdownCancelsInFlightBindOnFetch()
    {
        using var receiver = CreateReceiver();
        _client.FailingCreates = 1;
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken));
        _client.BlockNextCreate = true;
        var fetch = receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, TestContext.Current.CancellationToken);
        var bindStarted = _client.BlockedCreateStarted;
        var completedBeforeShutdown = fetch.IsCompleted;

        await receiver.Shutdown(InitializeTimeout, TestContext.Current.CancellationToken);
        var containers = await fetch.WaitAsync(TestContext.Current.CancellationToken);

        Assert.True(bindStarted, "The bind didn't start.");
        Assert.False(completedBeforeShutdown, "The bind didn't wait.");
        Assert.Empty(containers);
        Assert.Empty(Consumer.Fetches);
    }

    /// <summary>
    /// A redelivery goes through Orleans' <see cref="SimpleQueueCache"/> after the newer message it was overtaken by,
    /// and when the cache purges the containers, only the latest delivery of each message is acked.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RedeliveryIsReadInOrderFromSimpleQueueCacheAndLatestDeliveryIsAckedOnPurge()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var firstDelivery = new FakeNatsMessageAcknowledger();
        var second = new FakeNatsMessageAcknowledger();
        var redelivery = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger: firstDelivery), BinaryMessage(2, acknowledger: second));
        Consumer.Enqueue(BinaryMessage(1, numDelivered: 2, acknowledger: redelivery));
        IQueueCache cache = new SimpleQueueCache(100, _loggerFactory.CreateLogger(nameof(SimpleQueueCache)));
        var fetched = await FetchAsync(receiver);
        cache.AddToCache(fetched);
        cache.AddToCache(await FetchAsync(receiver));

        var cursorResult = cache.TryGetCacheCursor(PlacedStream, fetched[0].SequenceToken);
        var read = new List<ulong>();
        using (var cursor = Assert.IsType<IQueueCacheCursor>(cursorResult.Cursor, exactMatch: false))
        {
            while (cursor.MoveNextWithResult().Kind == QueueCacheCursorMoveResultKind.Success)
            {
                var container = Assert.IsType<NatsBatchContainer>(cursor.GetCurrent(out _));
                read.Add(container.SequenceToken.StreamSequence);
            }
        }

        var purged = new List<IBatchContainer>();
        while (cache.TryPurgeFromCache(out var items))
        {
            purged.AddRange(items);
        }

        await receiver.MessagesDeliveredAsync(purged, TestContext.Current.CancellationToken);

        Assert.Equal([1UL, 2UL, 1UL], read);
        Assert.Equal(0, firstDelivery.Acks);
        Assert.Equal(1, second.Acks);
        Assert.Equal(1, redelivery.Acks);
    }

    /// <summary>
    /// A container copied by the Orleans serializer is acked when it is reported as delivered, because the receiver
    /// acks by the token, not by the container instance.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task SerializedCopyOfContainerIsAckedWhenDelivered()
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer>();
        using var receiver = await CreateInitializedReceiverAsync();
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(7, acknowledger: acknowledger));
        var original = Assert.Single(await FetchAsync(receiver));
        var copy = Assert.IsType<NatsBatchContainer>(
            serializer.Deserialize<IBatchContainer>(serializer.SerializeToArray(original)));

        await receiver.MessagesDeliveredAsync([copy], TestContext.Current.CancellationToken);

        Assert.NotSame(original, copy);
        Assert.Equal(1, acknowledger.Acks);
    }

    /// <summary>
    /// When <see cref="IQueueAdapterReceiver.Initialize(TimeSpan)"/> fails, the next fetch binds the consumer and
    /// fetches: Orleans calls <c>Initialize</c> only once, and expects the receiver to recover on its own.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task FetchBindsConsumerAfterFailedInitialize()
    {
        using var receiver = CreateReceiver();
        _client.FailingCreates = 1;
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken));
        Consumer.Enqueue(BinaryMessage(1));

        var containers = await FetchAsync(receiver);

        Assert.Single(containers);
        Assert.Equal(2, _client.Created.Count);
    }

    /// <summary>
    /// While the consumer can't be bound, a fetch throws the binding failure, so Orleans logs it and retries, and
    /// fetches nothing.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task FetchThrowsWhileConsumerCannotBeBound()
    {
        using var receiver = CreateReceiver();
        _client.FailingCreates = 2;
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken));

        await Assert.ThrowsAsync<InvalidOperationException>(() => FetchAsync(receiver));

        Assert.Empty(Consumer.Fetches);
    }

    /// <summary>
    /// A receiver that is bound doesn't create its consumer again on a fetch.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task FetchDoesNotBindAgainWhenBound()
    {
        using var receiver = await CreateInitializedReceiverAsync();

        await FetchAsync(receiver);
        await FetchAsync(receiver);

        Assert.Single(_client.Created);
    }

    /// <summary>
    /// After <see cref="IQueueAdapterReceiver.Shutdown(TimeSpan)"/>, a receiver whose <c>Initialize</c> failed
    /// doesn't try to bind on a fetch.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task FetchAfterShutdownDoesNotBind()
    {
        using var receiver = CreateReceiver();
        _client.FailingCreates = 1;
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken));
        await receiver.Shutdown(InitializeTimeout, TestContext.Current.CancellationToken);

        var containers = await FetchAsync(receiver);

        Assert.Empty(containers);
        Assert.Single(_client.Created);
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

    private static NatsReceivedMessage StructuredMessage(ulong sequence)
    {
        var data = new JsonEventFormatter().EncodeStructuredModeMessage(CreateEvent(sequence), out var contentType);
        var headers = new NatsHeaders { ["Content-Type"] = contentType.ToString() };
        return new(Subject, headers, data, sequence, 1, new FakeNatsMessageAcknowledger());
    }

    private static NatsStreamSequenceToken[] Tokens(IList<IBatchContainer> containers) =>
        [.. containers.Select(container => Assert.IsType<NatsBatchContainer>(container).SequenceToken)];

    private static Task<IList<IBatchContainer>> FetchAsync(NatsQueueAdapterReceiver receiver) =>
        receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, TestContext.Current.CancellationToken);

    private static void AssertNotLogged(FakeLogger<NatsQueueAdapterReceiver>.LogEntry entry, params string[] values)
    {
        var logged = string.Join(
            '\n',
            entry.Properties.Values.Select(value => Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture)).Append(entry.Message));
        foreach (var value in values)
        {
            Assert.DoesNotContain(value, logged, StringComparison.Ordinal);
        }
    }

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

    private NatsQueueAdapterReceiver CreateReceiver(NatsStreamOptions? options = null) =>
        new(
            new NatsStreamProviderContext(
                ProviderName,
                options ?? new NatsStreamOptions(),
                _streamIdMapper,
                _formatter,
                _timeProvider,
                _loggerFactory.Add(_logger)),
            Partition,
            _client);

    private async Task<NatsQueueAdapterReceiver> CreateInitializedReceiverAsync(NatsStreamOptions? options = null)
    {
        var receiver = CreateReceiver(options);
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
