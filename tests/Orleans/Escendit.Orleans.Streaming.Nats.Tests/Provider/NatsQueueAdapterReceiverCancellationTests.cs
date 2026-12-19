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
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for the cancellation of a read of <see cref="NatsQueueAdapterReceiver"/> by the caller's token, as the
/// pulling agent cancels it when it stops before it shuts the receiver down, with a fake JetStream consumer, a fake
/// JetStream publisher, and a fake clock.
/// </summary>
public sealed class NatsQueueAdapterReceiverCancellationTests : IDisposable
{
    private const string ProviderName = "nats";
    private const int Partition = 6;
    private const string Organization = "org-01";
    private const string AggregateId = "order-12345";
    private const string PlacedType = "com.escendit.sales.order.placed.v1";
    private const string Subject = "events.6.org-01.sales.order.placed.v1.order-12345";

    private static readonly TimeSpan InitializeTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan AckWait = TimeSpan.FromSeconds(60);

    private readonly FakeNatsJetStreamConsumerClient _client = new();
    private readonly FakeNatsJetStreamPublisher _publisher = new();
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
    /// When the caller cancels its token during a fetch, the fetch returns no messages instead of throwing, so the
    /// pulling agent doesn't log the cancellation as a read error. The timeout only guards against a hang; the test
    /// waits for the fetch to complete, not for time to pass.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = 30_000)]
    public async Task CancelledTokenDuringFetchReturnsNoMessages()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var cancellation = new CancellationTokenSource();
        Consumer.BlockNextFetch = true;
        var fetch = receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, cancellation.Token);
        var fetchStarted = Consumer.BlockedFetchStarted;
        var completedBeforeCancel = fetch.IsCompleted;

        await cancellation.CancelAsync();
        var containers = await fetch.WaitAsync(TestContext.Current.CancellationToken);

        Assert.True(fetchStarted, "The fetch didn't start.");
        Assert.False(completedBeforeCancel, "The fetch didn't wait.");
        Assert.Empty(containers);
    }

    /// <summary>
    /// A fetch cancelled by the caller doesn't stop the receiver: the next fetch with a live token fetches again, and
    /// its messages are acked when Orleans delivers them.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = 30_000)]
    public async Task FetchAfterCancelledFetchStillFetches()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var cancellation = new CancellationTokenSource();
        Consumer.BlockNextFetch = true;
        var cancelled = receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, cancellation.Token);
        await cancellation.CancelAsync();
        await cancelled.WaitAsync(TestContext.Current.CancellationToken);
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger));

        var containers = await FetchAsync(receiver);
        await receiver.MessagesDeliveredAsync(containers, TestContext.Current.CancellationToken);

        var container = Assert.IsType<NatsBatchContainer>(Assert.Single(containers));
        Assert.Equal(1UL, container.SequenceToken.StreamSequence);
        Assert.Equal(2, Consumer.Fetches.Count);
        Assert.Equal(1, acknowledger.Acks);
    }

    /// <summary>
    /// When the caller cancels its token during a consumer bind on a fetch after a failed initialize, the fetch
    /// returns no messages instead of throwing. The timeout only guards against a hang; the test waits for the fetch
    /// to complete, not for time to pass.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = 30_000)]
    public async Task CancelledTokenDuringBindReturnsNoMessages()
    {
        using var receiver = CreateReceiver();
        using var cancellation = new CancellationTokenSource();
        _client.FailingCreates = 1;
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken));
        _client.BlockNextCreate = true;
        var fetch = receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, cancellation.Token);
        var bindStarted = _client.BlockedCreateStarted;
        var completedBeforeCancel = fetch.IsCompleted;

        await cancellation.CancelAsync();
        var containers = await fetch.WaitAsync(TestContext.Current.CancellationToken);

        Assert.True(bindStarted, "The bind didn't start.");
        Assert.False(completedBeforeCancel, "The bind didn't wait.");
        Assert.Empty(containers);
        Assert.Empty(Consumer.Fetches);
    }

    /// <summary>
    /// When the caller's token cancels an in-progress ack, the read returns no messages instead of throwing, and
    /// doesn't fetch. The pending message stays pending, so it's still acked when Orleans delivers it.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CancelledTokenDuringInProgressAckReturnsNoMessages()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var cancellation = new CancellationTokenSource();
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger));
        var pending = await FetchAsync(receiver);
        _timeProvider.Advance(AckWait / 2);
        await cancellation.CancelAsync();
        acknowledger.Exception = new OperationCanceledException(cancellation.Token);

        var containers = await receiver.GetQueueMessagesAsync(
            QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG,
            cancellation.Token);
        acknowledger.Exception = null;
        await receiver.MessagesDeliveredAsync(pending, TestContext.Current.CancellationToken);

        Assert.Empty(containers);
        Assert.Single(Consumer.Fetches);
        Assert.Equal(1, acknowledger.InProgressAcks);
        Assert.Equal(1, acknowledger.Acks);
    }

    /// <summary>
    /// When the caller's token cancels the move of a dead letter, the read returns no messages instead of throwing:
    /// the dead letter isn't terminated, and none of the batch becomes pending, so JetStream delivers all of it again
    /// after its ack wait.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CancelledTokenDuringDeadLetterMoveReturnsNoMessages()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var cancellation = new CancellationTokenSource();
        _publisher.Publishing = cancellation.Cancel;
        _publisher.Exception = new OperationCanceledException(cancellation.Token);
        var undecodable = new FakeNatsMessageAcknowledger();
        var decodable = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(UndecodableMessage(41, undecodable), BinaryMessage(42, decodable));

        var containers = await receiver.GetQueueMessagesAsync(
            QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG,
            cancellation.Token);
        _publisher.Publishing = null;
        _publisher.Exception = null;
        _timeProvider.Advance(AckWait / 2);
        await FetchAsync(receiver);

        Assert.Empty(containers);
        Assert.Equal(2, Consumer.Fetches.Count);
        Assert.Single(_publisher.Published);
        Assert.Equal(0, undecodable.Terms);
        Assert.Equal(0, decodable.InProgressAcks);
    }

    /// <summary>
    /// A fetch that throws <see cref="OperationCanceledException"/> while neither the caller's token nor the
    /// receiver's shutdown is cancelled still throws, so the pulling agent logs it and tries again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CancelledFetchWithoutCancelledTokenThrows()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        Consumer.FetchException = new OperationCanceledException();

        await Assert.ThrowsAsync<OperationCanceledException>(() => FetchAsync(receiver));

        Assert.Single(Consumer.Fetches);
    }

    /// <summary>
    /// A consumer bind on a fetch after a failed initialize that throws <see cref="OperationCanceledException"/>
    /// while neither the caller's token nor the receiver's shutdown is cancelled still throws, so the pulling agent
    /// logs it and tries again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CancelledBindWithoutCancelledTokenThrows()
    {
        using var receiver = CreateReceiver();
        _client.FailingCreates = 1;
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken));
        _client.FailingCreates = 1;
        _client.Exception = new OperationCanceledException();

        await Assert.ThrowsAsync<OperationCanceledException>(() => FetchAsync(receiver));

        Assert.Empty(Consumer.Fetches);
    }

    /// <summary>
    /// An in-progress ack that throws <see cref="OperationCanceledException"/> while neither the caller's token nor
    /// the receiver's shutdown is cancelled still throws, so the pulling agent logs it and tries again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CancelledInProgressAckWithoutCancelledTokenThrows()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        var acknowledger = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(BinaryMessage(1, acknowledger));
        await FetchAsync(receiver);
        _timeProvider.Advance(AckWait / 2);
        acknowledger.Exception = new OperationCanceledException();

        await Assert.ThrowsAsync<OperationCanceledException>(() => FetchAsync(receiver));

        Assert.Single(Consumer.Fetches);
        Assert.Equal(1, acknowledger.InProgressAcks);
    }

    /// <summary>
    /// A dead-letter move that throws <see cref="OperationCanceledException"/> while neither the caller's token nor
    /// the receiver's shutdown is cancelled still throws, so the pulling agent logs it and tries again. The dead
    /// letter isn't terminated, so JetStream delivers it again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CancelledDeadLetterMoveWithoutCancelledTokenThrows()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        _publisher.Exception = new OperationCanceledException();
        var undecodable = new FakeNatsMessageAcknowledger();
        Consumer.Enqueue(UndecodableMessage(41, undecodable));

        await Assert.ThrowsAsync<OperationCanceledException>(() => FetchAsync(receiver));

        Assert.Single(_publisher.Published);
        Assert.Equal(0, undecodable.Terms);
    }

    private static CloudEvent CreateEvent(ulong sequence)
    {
        var cloudEvent = new CloudEvent(CloudEventAttributes.KnownExtensions)
        {
            Id = $"evt-{sequence}",
            Source = new Uri("urn:escendit:sales"),
            Type = PlacedType,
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
            Encoding.UTF8.GetBytes("{\"orderId\":\"order-12345\"}"),
            sequence,
            1,
            acknowledger);

    private static Task<IList<IBatchContainer>> FetchAsync(NatsQueueAdapterReceiver receiver) =>
        receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, TestContext.Current.CancellationToken);

    private NatsReceivedMessage BinaryMessage(ulong sequence, FakeNatsMessageAcknowledger acknowledger)
    {
        var encoded = _formatter.Encode(CreateEvent(sequence));
        return new(Subject, encoded.Headers, encoded.Data, sequence, 1, acknowledger);
    }

    private NatsQueueAdapterReceiver CreateReceiver()
    {
        var options = new NatsStreamOptions { BackOff = [], AckWait = AckWait };
        return new(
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
    }

    private async Task<NatsQueueAdapterReceiver> CreateInitializedReceiverAsync()
    {
        var receiver = CreateReceiver();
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
