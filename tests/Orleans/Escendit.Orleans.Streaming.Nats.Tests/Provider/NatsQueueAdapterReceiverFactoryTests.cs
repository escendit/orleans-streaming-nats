// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Mapping;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Streams;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsQueueAdapterReceiverFactory"/>, with a fake consumer client.
/// </summary>
public sealed class NatsQueueAdapterReceiverFactoryTests : IDisposable
{
    private const string ProviderName = "nats";

    private readonly FakeNatsJetStreamConsumerClient _consumerClient = new();
    private readonly NatsPartitionQueueMapper _queueMapper = new(ProviderName, NatsStreamOptions.DefaultPartitionCount);
    private readonly FakeLoggerFactory _loggerFactory = new();

    /// <summary>
    /// Disposes the fake logger factory.
    /// </summary>
    public void Dispose() => _loggerFactory.Dispose();

    /// <summary>
    /// The receiver of a queue consumes the partition of the queue, through the durable consumer of that partition.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateReturnsReceiverForQueuePartition()
    {
        var factory = CreateFactory(new NatsStreamOptions { ConsumerPrefix = "domain-server" });
        var queue = _queueMapper.GetAllQueues().ElementAt(6);

        using var receiver = factory.Create(queue);
        await receiver.Initialize(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        var created = Assert.Single(_consumerClient.Created);
        Assert.Equal("domain-server-6", receiver.ConsumerName);
        Assert.Equal("domain-server-6", created.Config.Name);
        Assert.Equal("events.6.>", created.Config.FilterSubject);
    }

    /// <summary>
    /// A queue that isn't one of the provider's queues has no receiver.
    /// </summary>
    [Fact]
    public void CreateForUnknownQueueThrows()
    {
        var factory = CreateFactory();

        Assert.Throws<ArgumentException>(() => factory.Create(QueueId.GetQueueId("other", 6, 0)));
    }

    /// <summary>
    /// A created receiver is found by its queue, so the delivery failure handler of the queue can reach it.
    /// </summary>
    [Fact]
    public void CreatedReceiverIsFoundByItsQueue()
    {
        var factory = CreateFactory();
        var queue = _queueMapper.GetAllQueues().ElementAt(6);

        using var receiver = factory.Create(queue);

        Assert.True(factory.TryGetReceiver(queue, out var found));
        Assert.Same(receiver, found);
        Assert.False(factory.TryGetReceiver(_queueMapper.GetAllQueues().ElementAt(7), out _));
    }

    /// <summary>
    /// A receiver created again for a queue replaces the earlier one: the queue's pulling agent was restarted.
    /// </summary>
    [Fact]
    public void NewerReceiverReplacesOlderOne()
    {
        var factory = CreateFactory();
        var queue = _queueMapper.GetAllQueues().ElementAt(6);

        using var older = factory.Create(queue);
        using var newer = factory.Create(queue);

        Assert.True(factory.TryGetReceiver(queue, out var found));
        Assert.Same(newer, found);
    }

    private NatsQueueAdapterReceiverFactory CreateFactory(NatsStreamOptions? options = null) =>
        new(
            new NatsStreamProviderContext(
                ProviderName,
                options ?? new NatsStreamOptions(),
                new DefaultCloudEventStreamIdMapper(),
                new NatsCloudEventFormatter(),
                new FakeTimeProvider(),
                _loggerFactory,
                new NatsStreamingMetrics(ProviderName, NatsStreamOptions.DefaultStreamName, meterFactory: null)),
            _queueMapper,
            _consumerClient,
            new FakeNatsJetStreamPublisher());
}
