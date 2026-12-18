// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Diagnostics.Metrics;
using System.Text.Json;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Mapping;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Configuration;
using global::Orleans.Providers.Streams.Common;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsQueueAdapterFactory"/>: the wiring of the adapter, the queue mapper, the cache, and the
/// failure handler, and the services <see cref="NatsQueueAdapterFactory.Create(IServiceProvider, object?)"/> resolves.
/// </summary>
public sealed class NatsQueueAdapterFactoryTests : IDisposable
{
    private const string ProviderName = "nats";
    private const string OtherProviderName = "other";

    private readonly FakeNatsJetStreamPublisher _publisher = new();
    private readonly FakeNatsJetStreamConsumerClient _consumerClient = new();
    private readonly FakeLoggerFactory _loggerFactory = new();
    private readonly NatsStreamProviderLifetime _lifetime = new(ProviderName);

    /// <summary>
    /// Disposes the fake logger factory and the lifetime.
    /// </summary>
    public void Dispose()
    {
        _loggerFactory.Dispose();
        _lifetime.Dispose();
    }

    /// <summary>
    /// The queue mapper has one queue per partition, named after the provider.
    /// </summary>
    [Fact]
    public void GetStreamQueueMapperReturnsPartitionMapperWithPartitionCountQueues()
    {
        var factory = CreateFactory(new NatsStreamOptions { PartitionCount = 4 });

        var mapper = Assert.IsType<NatsPartitionQueueMapper>(factory.GetStreamQueueMapper());

        Assert.Equal(4, mapper.PartitionCount);
        Assert.All(mapper.GetAllQueues(), queue => Assert.Equal(ProviderName, queue.GetStringNamePrefix()));
    }

    /// <summary>
    /// The factory hands out the same queue mapper every time.
    /// </summary>
    [Fact]
    public void GetStreamQueueMapperReturnsTheSameMapper()
    {
        var factory = CreateFactory();

        Assert.Same(factory.GetStreamQueueMapper(), factory.GetStreamQueueMapper());
    }

    /// <summary>
    /// The adapter is named after the provider.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateAdapterReturnsAdapterNamedAfterTheProvider()
    {
        var factory = CreateFactory();

        var adapter = await factory.CreateAdapter(TestContext.Current.CancellationToken);

        Assert.IsType<NatsQueueAdapter>(adapter);
        Assert.Equal(ProviderName, adapter.Name);
    }

    /// <summary>
    /// The adapter creates a receiver for each queue of the factory's mapper, and consumes it through the factory's
    /// consumer client.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateReceiverUsesTheQueuesOfTheMapper()
    {
        var factory = CreateFactory(new NatsStreamOptions { PartitionCount = 4 });
        var adapter = await factory.CreateAdapter(TestContext.Current.CancellationToken);
        var queue = factory.GetStreamQueueMapper().GetAllQueues().ElementAt(3);

        using var receiver = Assert.IsType<NatsQueueAdapterReceiver>(adapter.CreateReceiver(queue));
        await receiver.Initialize(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        var created = Assert.Single(_consumerClient.Created);
        Assert.Equal("events.3.>", created.Config.FilterSubject);
    }

    /// <summary>
    /// A queue of another provider has no receiver.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateReceiverForForeignQueueThrows()
    {
        var factory = CreateFactory();
        var adapter = await factory.CreateAdapter(TestContext.Current.CancellationToken);

        Assert.Throws<ArgumentException>(() => adapter.CreateReceiver(QueueId.GetQueueId(OtherProviderName, 0, 0)));
    }

    /// <summary>
    /// The adapter refuses to publish once the factory's lifetime token is cancelled.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task PublishAfterShutdownIsCancelled()
    {
        var factory = CreateFactory(lifetimeToken: new CancellationToken(canceled: true));
        var adapter = await factory.CreateAdapter(TestContext.Current.CancellationToken);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => adapter.QueueMessageBatchAsync(global::Orleans.Runtime.StreamId.Create("ns", "key"), Array.Empty<object>(), null, []));

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// The factory returns the cache it was created with.
    /// </summary>
    [Fact]
    public void GetQueueAdapterCacheReturnsTheCache()
    {
        var cache = new SimpleQueueAdapterCache(new SimpleQueueCacheOptions(), ProviderName, _loggerFactory);
        var factory = CreateFactory(cache: cache);

        Assert.Same(cache, factory.GetQueueAdapterCache());
    }

    /// <summary>
    /// Until the dead-letter stream exists, a delivery failure is ignored and doesn't fault the subscription.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task GetDeliveryFailureHandlerReturnsNatsHandlerThatDoesNotFault()
    {
        var factory = CreateFactory();
        var queue = factory.GetStreamQueueMapper().GetAllQueues().First();

        var handler = await factory.GetDeliveryFailureHandler(queue);

        Assert.IsType<NatsStreamFailureHandler>(handler);
        Assert.False(handler.ShouldFaultSubsriptionOnError);
    }

    /// <summary>
    /// The delivery failure handler of a queue reaches the receiver the adapter created for that queue: a failed
    /// last delivery goes to the dead-letter stream.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DeliveryFailureHandlerReachesTheReceiverOfItsQueue()
    {
        var factory = CreateFactory(new NatsStreamOptions { MaxDeliver = 1, BackOff = [] });
        var queue = factory.GetStreamQueueMapper().GetAllQueues().First();
        var acknowledger = new FakeNatsMessageAcknowledger();
        var (receiver, container) = await FetchOneThroughAdapterAsync(factory, queue, acknowledger);
        using (receiver)
        {
            _publisher.Ack = _ => new("EVENTS_DLQ", 1, Duplicate: false);

            var handler = await factory.GetDeliveryFailureHandler(queue);
            await handler.OnDeliveryFailure(GuidId.GetNewGuidId(), ProviderName, container.StreamId, container.SequenceToken);
        }

        Assert.Equal("dlq.events.events.0.org-01.x", Assert.Single(_publisher.Published).Subject);
        Assert.Equal(1, acknowledger.Terms);
    }

    /// <summary>
    /// <see cref="NatsQueueAdapterFactory.Create(IServiceProvider, object?)"/> uses the named options of the provider,
    /// and a simple queue cache.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateUsesTheNamedOptionsAndSimpleCache()
    {
        var services = CreateServices();
        services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        services.Configure<NatsStreamOptions>(ProviderName, options => options.PartitionCount = 3);
        services.Configure<NatsStreamOptions>(OtherProviderName, options => options.PartitionCount = 5);
        await using var provider = services.BuildServiceProvider();

        var factory = NatsQueueAdapterFactory.Create(provider, ProviderName);

        Assert.Equal(ProviderName, factory.Context.Name);
        Assert.Equal(3, factory.Context.Options.PartitionCount);
        Assert.Equal(3, Assert.IsType<NatsPartitionQueueMapper>(factory.GetStreamQueueMapper()).PartitionCount);
        Assert.IsType<SimpleQueueAdapterCache>(factory.GetQueueAdapterCache());
    }

    /// <summary>
    /// The provider's metrics use the meter factory of the host, when there is one.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateUsesRegisteredMeterFactory()
    {
        using var meterFactory = new FakeMeterFactory();
        var services = CreateServices();
        services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        services.AddSingleton<IMeterFactory>(meterFactory);
        await using var provider = services.BuildServiceProvider();

        var factory = NatsQueueAdapterFactory.Create(provider, ProviderName);

        Assert.Same(meterFactory, factory.Context.Metrics.Meter.Scope);
    }

    /// <summary>
    /// Without a meter factory in the container, the provider's metrics create their own meter.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateWithoutMeterFactoryCreatesOwnMeter()
    {
        var services = CreateServices();
        services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        await using var provider = services.BuildServiceProvider();

        var factory = NatsQueueAdapterFactory.Create(provider, ProviderName);

        Assert.Equal(NatsStreamingTelemetry.Name, factory.Context.Metrics.Meter.Name);
        Assert.Null(factory.Context.Metrics.Meter.Scope);
    }

    /// <summary>
    /// The factory's publishes are cancelled by the provider's lifetime.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateUsesTheLifetimeOfTheProvider()
    {
        var services = CreateServices();
        services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        await using var provider = services.BuildServiceProvider();
        var factory = NatsQueueAdapterFactory.Create(provider, ProviderName);
        var adapter = await factory.CreateAdapter(TestContext.Current.CancellationToken);
        var lifecycle = new FakeLifecycle();
        provider.GetRequiredKeyedService<NatsStreamProviderLifetime>(ProviderName)
            .Participate((global::Orleans.Runtime.ISiloLifecycle)lifecycle);

        await lifecycle.StopAsync(TestContext.Current.CancellationToken);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => adapter.QueueMessageBatchAsync(global::Orleans.Runtime.StreamId.Create("ns", "key"), Array.Empty<object>(), null, []));
    }

    /// <summary>
    /// A connection keyed by the provider name wins over the unkeyed one.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ResolveConnectionUsesKeyedConnectionWhenPresent()
    {
        await using var keyed = new NatsConnection();
        await using var unkeyed = new NatsConnection();
        var services = new ServiceCollection();
        services.AddKeyedSingleton<INatsConnection>(ProviderName, keyed);
        services.AddSingleton<INatsConnection>(unkeyed);
        await using var provider = services.BuildServiceProvider();

        var connection = NatsQueueAdapterFactory.ResolveConnection(provider, ProviderName);

        Assert.Same(keyed, connection);
    }

    /// <summary>
    /// Without a connection keyed by the provider name, the unkeyed one is used; one keyed by another provider isn't.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ResolveConnectionFallsBackToUnkeyedConnection()
    {
        await using var other = new NatsConnection();
        await using var unkeyed = new NatsConnection();
        var services = new ServiceCollection();
        services.AddKeyedSingleton<INatsConnection>(OtherProviderName, other);
        services.AddSingleton<INatsConnection>(unkeyed);
        await using var provider = services.BuildServiceProvider();

        var connection = NatsQueueAdapterFactory.ResolveConnection(provider, ProviderName);

        Assert.Same(unkeyed, connection);
    }

    /// <summary>
    /// A stream ID mapper keyed by the provider name is used by the provider.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateUsesKeyedStreamIdMapperWhenPresent()
    {
        var mapper = new FakeCloudEventStreamIdMapper();
        var services = CreateServices();
        services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        services.AddKeyedSingleton<ICloudEventStreamIdMapper>(ProviderName, mapper);
        await using var provider = services.BuildServiceProvider();

        var factory = NatsQueueAdapterFactory.Create(provider, ProviderName);

        Assert.Same(mapper, factory.Context.StreamIdMapper);
    }

    /// <summary>
    /// Without a keyed mapper, the provider uses the default mapper, with the configured type prefix.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateUsesDefaultMapperWithTheConfiguredTypePrefix()
    {
        var services = CreateServices();
        services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        services.Configure<NatsStreamOptions>(ProviderName, options => options.TypePrefix = "com.example.");
        await using var provider = services.BuildServiceProvider();

        var factory = NatsQueueAdapterFactory.Create(provider, ProviderName);

        var mapper = Assert.IsType<DefaultCloudEventStreamIdMapper>(factory.Context.StreamIdMapper);
        Assert.Equal("com.example.", mapper.TypePrefix);
    }

    /// <summary>
    /// A mapper keyed by another provider, or an unkeyed one, isn't used: one provider's mapper can't leak into
    /// another.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateIgnoresMapperKeyedByAnotherProvider()
    {
        var services = CreateServices();
        services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        services.AddKeyedSingleton<ICloudEventStreamIdMapper>(OtherProviderName, new FakeCloudEventStreamIdMapper());
        services.AddSingleton<ICloudEventStreamIdMapper>(new FakeCloudEventStreamIdMapper());
        await using var provider = services.BuildServiceProvider();

        var factory = NatsQueueAdapterFactory.Create(provider, ProviderName);

        Assert.IsType<DefaultCloudEventStreamIdMapper>(factory.Context.StreamIdMapper);
    }

    /// <summary>
    /// The factory is created for a named provider only.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateRejectsAKeyThatIsNotAName()
    {
        await using var provider = CreateServices().BuildServiceProvider();

        Assert.Throws<ArgumentException>(() => NatsQueueAdapterFactory.Create(provider, 42));
    }

    /// <summary>
    /// A key of white space only isn't a provider name.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateRejectsAWhitespaceKey()
    {
        await using var provider = CreateServices().BuildServiceProvider();

        Assert.Throws<ArgumentException>(() => NatsQueueAdapterFactory.Create(provider, "   "));
    }

    private static CloudEvent CreatePlacedEvent()
    {
        var cloudEvent = new CloudEvent(CloudEventAttributes.KnownExtensions)
        {
            Id = "evt-41",
            Source = new Uri("urn:escendit:sales"),
            Type = "com.escendit.sales.order.placed.v1",
            Time = new DateTimeOffset(2026, 12, 18, 10, 15, 30, TimeSpan.Zero),
            DataContentType = "application/json",
            Subject = "order-12345",
            Data = JsonDocument.Parse("{\"orderId\":\"order-12345\"}").RootElement,
        };
        cloudEvent[CloudEventAttributes.PartitionKey] = "org-01/sales/order/order-12345";
        cloudEvent[CloudEventAttributes.Organization] = "org-01";
        return cloudEvent;
    }

    private async Task<(NatsQueueAdapterReceiver Receiver, IBatchContainer Container)> FetchOneThroughAdapterAsync(
        NatsQueueAdapterFactory factory,
        QueueId queue,
        FakeNatsMessageAcknowledger acknowledger)
    {
        var adapter = await factory.CreateAdapter(TestContext.Current.CancellationToken);
        var receiver = (NatsQueueAdapterReceiver)adapter.CreateReceiver(queue);
        await receiver.Initialize(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        var encoded = new NatsCloudEventFormatter().Encode(CreatePlacedEvent());
        _consumerClient.Consumer.Enqueue(
            new NatsReceivedMessage("events.0.org-01.x", encoded.Headers, encoded.Data, 41, 1, acknowledger));
        var container = Assert.Single(await receiver.GetQueueMessagesAsync(10, TestContext.Current.CancellationToken));
        return (receiver, container);
    }

    private ServiceCollection CreateServices()
    {
        var services = new ServiceCollection();
        services.AddOptions();
        services.AddSingleton<ILoggerFactory>(_loggerFactory);
        services.AddKeyedSingleton(ProviderName, (_, _) => new NatsStreamProviderLifetime(ProviderName));
        return services;
    }

    private NatsQueueAdapterFactory CreateFactory(
        NatsStreamOptions? options = null,
        IQueueAdapterCache? cache = null,
        CancellationToken? lifetimeToken = null) =>
        new(
            new NatsStreamProviderContext(
                ProviderName,
                options ?? new NatsStreamOptions(),
                new DefaultCloudEventStreamIdMapper(),
                new NatsCloudEventFormatter(),
                new FakeTimeProvider(),
                _loggerFactory,
                new NatsStreamingMetrics(ProviderName, NatsStreamOptions.DefaultStreamName, meterFactory: null)),
            _publisher,
            _consumerClient,
            cache ?? new SimpleQueueAdapterCache(new SimpleQueueCacheOptions(), ProviderName, _loggerFactory),
            lifetimeToken ?? _lifetime.Token);
}
