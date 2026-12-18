// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using System.Diagnostics.Metrics;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Mapping;
using global::Orleans.Configuration;
using global::Orleans.Providers.Streams.Common;
using global::Orleans.Streams;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using NATS.Client.JetStream;

/// <summary>
/// The queue adapter factory of the NATS JetStream stream provider: wires the queue adapter, the queue mapper, the
/// queue cache, and the delivery failure handler of one provider.
/// </summary>
/// <remarks>
/// <para>
/// The factory builds one <see cref="NatsPartitionQueueMapper"/> (one queue per partition, named after the provider)
/// and shares it between <see cref="GetStreamQueueMapper"/> and the receivers, so both see the same queues. It also
/// builds one <see cref="NatsQueueAdapterReceiverFactory"/>, shared by the adapter, which creates the receivers, and
/// the delivery failure handlers, which find the receiver of their queue there.
/// </para>
/// <para>
/// <see cref="Create(IServiceProvider, object?)"/> is the entry point the hosting extensions register. It resolves
/// the services of the provider from the container (see there).
/// </para>
/// </remarks>
internal sealed class NatsQueueAdapterFactory : IQueueAdapterFactory
{
    private readonly INatsJetStreamPublisher _publisher;
    private readonly IQueueAdapterCache _cache;
    private readonly CancellationToken _lifetimeToken;
    private readonly NatsPartitionQueueMapper _queueMapper;
    private readonly NatsQueueAdapterReceiverFactory _receiverFactory;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsQueueAdapterFactory"/> class.
    /// </summary>
    /// <param name="context">The provider-wide services: the name and the options of the provider among them.</param>
    /// <param name="publisher">The JetStream publisher of the adapter.</param>
    /// <param name="consumerClient">Creates and binds the durable consumers of the receivers.</param>
    /// <param name="cache">The queue cache of the provider.</param>
    /// <param name="lifetimeToken">Cancelled when the provider shuts down; passed to every publish.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public NatsQueueAdapterFactory(
        NatsStreamProviderContext context,
        INatsJetStreamPublisher publisher,
        INatsJetStreamConsumerClient consumerClient,
        IQueueAdapterCache cache,
        CancellationToken lifetimeToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(consumerClient);
        ArgumentNullException.ThrowIfNull(cache);

        Context = context;
        _publisher = publisher;
        _cache = cache;
        _lifetimeToken = lifetimeToken;
        _queueMapper = new(context.Name, context.Options.PartitionCount);
        _receiverFactory = new(context, _queueMapper, consumerClient, publisher);
    }

    /// <summary>
    /// Gets the provider-wide services the adapter and the receivers share.
    /// </summary>
    /// <value>The provider context.</value>
    internal NatsStreamProviderContext Context { get; }

    /// <summary>
    /// Creates the factory of a named provider from the services of the silo or the client.
    /// </summary>
    /// <param name="services">The services.</param>
    /// <param name="key">The provider name.</param>
    /// <returns>The factory.</returns>
    /// <remarks>
    /// <list type="bullet">
    /// <item><description>The options are the named <see cref="NatsStreamOptions"/> of the provider.</description></item>
    /// <item><description>The connection is the <see cref="INatsConnection"/> keyed by the provider name, or else the
    /// unkeyed one (<see cref="ResolveConnection(IServiceProvider, string)"/>).</description></item>
    /// <item><description>The stream ID mapper is the <see cref="ICloudEventStreamIdMapper"/> keyed by the provider
    /// name, or else a <see cref="DefaultCloudEventStreamIdMapper"/> with <see cref="NatsStreamOptions.TypePrefix"/>.
    /// An unkeyed mapper isn't used, so one provider's mapper can't leak into another.</description></item>
    /// <item><description>The clock is the registered <see cref="TimeProvider"/>, or else
    /// <see cref="TimeProvider.System"/>.</description></item>
    /// <item><description>The meter of the provider's metrics (<see cref="NatsStreamingMetrics"/>) is created with the
    /// registered <see cref="IMeterFactory"/>, or else without a factory.</description></item>
    /// <item><description>The cache is a <see cref="SimpleQueueAdapterCache"/> with the named
    /// <see cref="SimpleQueueCacheOptions"/> of the provider.</description></item>
    /// <item><description>The lifetime token is the one of the <see cref="NatsStreamProviderLifetime"/> keyed by the
    /// provider name.</description></item>
    /// </list>
    /// </remarks>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="key"/> isn't a string with a character other than white space.</exception>
    /// <exception cref="InvalidOperationException">A required service isn't registered.</exception>
    public static NatsQueueAdapterFactory Create(IServiceProvider services, object? key)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (key is not string name || string.IsNullOrWhiteSpace(name))
        {
            throw new ArgumentException("The key of a NATS stream provider must be its name.", nameof(key));
        }

        var options = services.GetRequiredService<IOptionsMonitor<NatsStreamOptions>>().Get(name);
        var loggerFactory = services.GetRequiredService<ILoggerFactory>();
        var streamIdMapper = services.GetKeyedService<ICloudEventStreamIdMapper>(name)
            ?? new DefaultCloudEventStreamIdMapper(options.TypePrefix);
        var context = new NatsStreamProviderContext(
            name,
            options,
            streamIdMapper,
            new NatsCloudEventFormatter(),
            services.GetService<TimeProvider>() ?? TimeProvider.System,
            loggerFactory,
            new NatsStreamingMetrics(name, options.StreamName, services.GetService<IMeterFactory>()));

        var jetStream = new NatsJSContext(ResolveConnection(services, name));
        var cacheOptions = services.GetRequiredService<IOptionsMonitor<SimpleQueueCacheOptions>>().Get(name);
        var lifetime = services.GetRequiredKeyedService<NatsStreamProviderLifetime>(name);

        return new(
            context,
            new NatsJetStreamPublisher(jetStream),
            new NatsJetStreamConsumerClient(jetStream),
            new SimpleQueueAdapterCache(cacheOptions, name, loggerFactory),
            lifetime.Token);
    }

    /// <inheritdoc />
    public Task<IQueueAdapter> CreateAdapter() => CreateAdapter(CancellationToken.None);

    /// <inheritdoc />
    public Task<IQueueAdapter> CreateAdapter(CancellationToken cancellationToken) =>
        Task.FromResult<IQueueAdapter>(
            new NatsQueueAdapter(
                Context,
                _publisher,
                _receiverFactory,
                _lifetimeToken));

    /// <inheritdoc />
    public IQueueAdapterCache GetQueueAdapterCache() => _cache;

    /// <inheritdoc />
    public IStreamQueueMapper GetStreamQueueMapper() => _queueMapper;

    /// <inheritdoc />
    /// <remarks>
    /// A <see cref="NatsStreamFailureHandler"/> that hands a failed delivery to the receiver of the queue, and doesn't
    /// fault the subscription. The failed message is delivered again by JetStream, or moved to the dead-letter stream
    /// after the last delivery.
    /// </remarks>
    public Task<IStreamFailureHandler> GetDeliveryFailureHandler(QueueId queueId) =>
        Task.FromResult<IStreamFailureHandler>(new NatsStreamFailureHandler(queueId, _receiverFactory));

    /// <summary>
    /// Resolves the NATS connection of a provider: the one keyed by the provider name, or else the unkeyed one.
    /// </summary>
    /// <param name="services">The services.</param>
    /// <param name="name">The provider name.</param>
    /// <returns>The connection.</returns>
    /// <exception cref="InvalidOperationException">Neither connection is registered.</exception>
    internal static INatsConnection ResolveConnection(IServiceProvider services, string name) =>
        services.GetKeyedService<INatsConnection>(name) ?? services.GetRequiredService<INatsConnection>();
}
