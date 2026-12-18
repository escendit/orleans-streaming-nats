// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Orleans.Hosting;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Microsoft.Extensions.Options;
using Orleans.Configuration;

/// <summary>
/// Configures the options of a NATS JetStream stream provider.
/// </summary>
public static class NatsStreamConfiguratorExtensions
{
    /// <summary>
    /// Configures the NATS options of the provider.
    /// </summary>
    /// <param name="configurator">The configurator of the provider.</param>
    /// <param name="configureOptions">Configures the named <see cref="NatsStreamOptions"/> of the provider.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public static void ConfigureNats(
        this INatsStreamConfigurator configurator,
        Action<OptionsBuilder<NatsStreamOptions>> configureOptions)
    {
        ArgumentNullException.ThrowIfNull(configurator);
        ArgumentNullException.ThrowIfNull(configureOptions);

        configurator.Configure(configureOptions);
    }

    /// <summary>
    /// Sets the number of partitions of the provider (<see cref="NatsStreamOptions.PartitionCount"/>).
    /// </summary>
    /// <param name="configurator">The configurator of the provider.</param>
    /// <param name="partitionCount">The number of partitions: one queue, and one durable consumer, per partition.</param>
    /// <remarks>
    /// The partition count is part of the subject layout: an event's partition is the hash of its partition key modulo
    /// the partition count. Every silo and client of the provider must use the same count, and changing it moves
    /// events to other subjects and consumers.
    /// </remarks>
    /// <exception cref="ArgumentNullException"><paramref name="configurator"/> is <see langword="null"/>.</exception>
    public static void ConfigurePartitioning(this INatsStreamConfigurator configurator, int partitionCount)
    {
        ArgumentNullException.ThrowIfNull(configurator);

        configurator.ConfigureNats(options => options.Configure(value => value.PartitionCount = partitionCount));
    }

    /// <summary>
    /// Sets the size of the provider's queue cache (<see cref="SimpleQueueCacheOptions.CacheSize"/>).
    /// </summary>
    /// <param name="configurator">The configurator of the provider.</param>
    /// <param name="cacheSize">The number of messages the cache of each queue holds.</param>
    /// <exception cref="ArgumentNullException"><paramref name="configurator"/> is <see langword="null"/>.</exception>
    public static void ConfigureCache(
        this ISiloNatsStreamConfigurator configurator,
        int cacheSize = SimpleQueueCacheOptions.DEFAULT_CACHE_SIZE)
    {
        ArgumentNullException.ThrowIfNull(configurator);

        configurator.Configure<SimpleQueueCacheOptions>(options => options.Configure(value => value.CacheSize = cacheSize));
    }
}
