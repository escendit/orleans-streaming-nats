// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Orleans.Hosting;

using Escendit.Orleans.Streaming.Nats.Builder;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Mapping;
using NATS.Client.Core;

/// <summary>
/// Adds NATS JetStream stream providers to a client.
/// </summary>
/// <remarks>
/// <para>
/// The provider takes its NATS connection from the container: the <see cref="INatsConnection"/> keyed by the provider
/// name, or else the unkeyed one. The provider options hold no credentials; configure them on the connection.
/// </para>
/// <para>
/// The provider maps CloudEvents to streams with the <see cref="ICloudEventStreamIdMapper"/> keyed by the provider
/// name, for example <c>services.AddKeyedSingleton&lt;ICloudEventStreamIdMapper, MyMapper&gt;("my-provider")</c>, or else
/// with a <see cref="DefaultCloudEventStreamIdMapper"/> for <see cref="NatsStreamOptions.TypePrefix"/>.
/// </para>
/// <para>
/// The durable consumers of the provider are prefixed with the provider name
/// (<see cref="NatsStreamOptions.ConsumerPrefix"/>), unless the prefix is configured. The provider name must then be a
/// valid NATS name, like <see cref="NatsStreamOptions.StreamName"/>; for example, it must not contain <c>.</c>.
/// </para>
/// <para>
/// The options are validated when the host starts: invalid options, or a missing connection, stop the start with an
/// <see cref="Microsoft.Extensions.Options.OptionsValidationException"/> that names the provider.
/// </para>
/// <para>
/// A client only publishes: Orleans creates no pulling agents, and so no receivers, on a client. Use the same options
/// as the silos, so that the client publishes to the same subjects and partitions.
/// </para>
/// </remarks>
public static class NatsClientBuilderExtensions
{
    /// <summary>
    /// Adds a NATS JetStream stream provider with the default options.
    /// </summary>
    /// <param name="builder">The client builder.</param>
    /// <param name="name">The provider name.</param>
    /// <returns><paramref name="builder"/>, for chaining.</returns>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space only.</exception>
    public static IClientBuilder AddNatsStreams(this IClientBuilder builder, string name) =>
        builder.AddNatsStreams(name, (Action<IClusterClientNatsStreamConfigurator>)(static _ => { }));

    /// <summary>
    /// Adds a NATS JetStream stream provider, and configures it.
    /// </summary>
    /// <param name="builder">The client builder.</param>
    /// <param name="name">The provider name.</param>
    /// <param name="configure">Configures the provider.</param>
    /// <returns><paramref name="builder"/>, for chaining.</returns>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space only.</exception>
    public static IClientBuilder AddNatsStreams(this IClientBuilder builder, string name, Action<IClusterClientNatsStreamConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(configure);

        configure(new ClusterClientNatsStreamConfigurator(name, builder));
        return builder;
    }

    /// <summary>
    /// Adds a NATS JetStream stream provider, and configures its NATS options.
    /// </summary>
    /// <param name="builder">The client builder.</param>
    /// <param name="name">The provider name.</param>
    /// <param name="configureOptions">Configures the <see cref="NatsStreamOptions"/> of the provider.</param>
    /// <returns><paramref name="builder"/>, for chaining.</returns>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space only.</exception>
    public static IClientBuilder AddNatsStreams(this IClientBuilder builder, string name, Action<NatsStreamOptions> configureOptions)
    {
        ArgumentNullException.ThrowIfNull(configureOptions);

        return builder.AddNatsStreams(
            name,
            (IClusterClientNatsStreamConfigurator configurator) => configurator.ConfigureNats(options => options.Configure(configureOptions)));
    }
}
