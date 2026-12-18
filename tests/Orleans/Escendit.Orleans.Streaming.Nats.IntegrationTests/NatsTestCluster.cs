// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using global::Orleans.Hosting;
using global::Orleans.TestingHost;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream;

/// <summary>
/// An Orleans test cluster whose silos use a NATS stream provider on the test's own JetStream stream.
/// </summary>
internal sealed class NatsTestCluster : IAsyncDisposable
{
    private NatsTestCluster(InProcessTestCluster cluster, NatsTestNames names, ReceivedEvents received)
    {
        Cluster = cluster;
        Names = names;
        Received = received;
    }

    /// <summary>
    /// Gets the Orleans test cluster.
    /// </summary>
    /// <value>The cluster.</value>
    public InProcessTestCluster Cluster { get; }

    /// <summary>
    /// Gets the names of the test.
    /// </summary>
    /// <value>The names.</value>
    public NatsTestNames Names { get; }

    /// <summary>
    /// Gets the events the consumer grains have received.
    /// </summary>
    /// <value>The received events.</value>
    public ReceivedEvents Received { get; }

    /// <summary>
    /// Gets the producer grain of the test's provider.
    /// </summary>
    /// <value>The producer grain.</value>
    public IEventProducerGrain Producer => Cluster.Client.GetGrain<IEventProducerGrain>(Names.Provider);

    /// <summary>
    /// Creates the builder of a cluster with a NATS stream provider on the test's stream. The caller may configure it
    /// further, builds it, and deploys it.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    /// <param name="names">The names of the test.</param>
    /// <param name="received">Records the events the consumer grains receive.</param>
    /// <param name="silos">The number of silos.</param>
    /// <param name="configure">Configures the provider's options further.</param>
    /// <param name="configureSilo">Configures each silo further, for example the provider's pulling agent.</param>
    /// <returns>The builder.</returns>
    public static InProcessTestClusterBuilder CreateBuilder(
        NatsContainerFixture nats,
        NatsTestNames names,
        ReceivedEvents received,
        short silos = 1,
        Action<NatsStreamOptions>? configure = null,
        Action<ISiloBuilder>? configureSilo = null)
    {
        var url = nats.ConnectionString;
        var builder = new InProcessTestClusterBuilder(silos);
        builder.ConfigureSilo((_, silo) =>
        {
            silo.Services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = url }));
            silo.Services.AddSingleton(received);
            silo.AddMemoryGrainStorage("PubSubStore");
            silo.AddNatsStreams(names.Provider, options =>
            {
                options.StreamName = names.Stream;
                options.SubjectPrefix = names.SubjectPrefix;
                options.DeadLetterStreamName = names.DeadLetterStream;
                options.DeadLetterSubjectPrefix = names.DeadLetterSubjectPrefix;
                configure?.Invoke(options);
            });
            configureSilo?.Invoke(silo);
        });

        return builder;
    }

    /// <summary>
    /// Creates the test's streams, and starts a cluster on them.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    /// <param name="cancellationToken">Cancels the start.</param>
    /// <param name="silos">The number of silos.</param>
    /// <param name="configure">Configures the provider's options further.</param>
    /// <param name="configureSilo">Configures each silo further, for example the provider's pulling agent.</param>
    /// <returns>The started cluster.</returns>
    public static async Task<NatsTestCluster> StartAsync(
        NatsContainerFixture nats,
        CancellationToken cancellationToken,
        short silos = 1,
        Action<NatsStreamOptions>? configure = null,
        Action<ISiloBuilder>? configureSilo = null)
    {
        ArgumentNullException.ThrowIfNull(nats);

        var names = NatsTestNames.ForCurrentTest();
        await using (var connection = nats.Connect())
        {
            await NatsTestStream.CreateAsync(new NatsJSContext(connection), names, cancellationToken);
        }

        return await DeployAsync(nats, names, cancellationToken, silos, configure, configureSilo);
    }

    /// <summary>
    /// Starts a cluster with the given names, without creating the streams first: the provider verifies or
    /// provisions them.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    /// <param name="names">The names of the test.</param>
    /// <param name="cancellationToken">Cancels the start.</param>
    /// <param name="silos">The number of silos.</param>
    /// <param name="configure">Configures the provider's options further.</param>
    /// <param name="configureSilo">Configures each silo further, for example the provider's pulling agent.</param>
    /// <param name="received">Records the events the consumer grains receive. A cluster that replaces a stopped one
    /// can share the stopped one's record; by default, the cluster gets its own.</param>
    /// <returns>The started cluster.</returns>
    public static async Task<NatsTestCluster> DeployAsync(
        NatsContainerFixture nats,
        NatsTestNames names,
        CancellationToken cancellationToken,
        short silos = 1,
        Action<NatsStreamOptions>? configure = null,
        Action<ISiloBuilder>? configureSilo = null,
        ReceivedEvents? received = null)
    {
        received ??= new ReceivedEvents();
        var cluster = CreateBuilder(nats, names, received, silos, configure, configureSilo).Build();
        try
        {
            await cluster.DeployAsync(cancellationToken);
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }

        return new(cluster, names, received);
    }

    /// <summary>
    /// Subscribes a consumer grain to a stream.
    /// </summary>
    /// <param name="streamNamespace">The namespace of the stream.</param>
    /// <param name="streamKey">The key of the stream.</param>
    /// <param name="suffix">Tells apart several consumers of the same stream.</param>
    /// <returns>The consumer grain.</returns>
    public async Task<IEventConsumerGrain> SubscribeAsync(string streamNamespace, string streamKey, string suffix = "")
    {
        var consumer = Cluster.Client.GetGrain<IEventConsumerGrain>(
            EventConsumerGrain.CreateKey(Names.Provider, streamNamespace, streamKey, suffix));
        await consumer.SubscribeAsync();
        return consumer;
    }

    /// <summary>
    /// Waits until a consumer has received at least a number of events.
    /// </summary>
    /// <param name="consumer">The consumer grain.</param>
    /// <param name="count">The number of events.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The events the consumer has received, in the order it received them.</returns>
    public Task<IReadOnlyList<ReceivedEvent>> WaitForAsync(IEventConsumerGrain consumer, int count, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(consumer);

        return Received.WaitForAsync(consumer.GetPrimaryKeyString(), count, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() => Cluster.DisposeAsync();
}
