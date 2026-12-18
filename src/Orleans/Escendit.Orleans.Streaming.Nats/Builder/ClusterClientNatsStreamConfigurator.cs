// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Builder;

using Escendit.Orleans.Streaming.Nats.Hosting;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans;
using global::Orleans.Hosting;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Configures a NATS JetStream stream provider on a client: registers the queue adapter factory, the validated
/// options, and the provider's lifetime.
/// </summary>
internal sealed class ClusterClientNatsStreamConfigurator : ClusterClientPersistentStreamConfigurator, IClusterClientNatsStreamConfigurator
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ClusterClientNatsStreamConfigurator"/> class.
    /// </summary>
    /// <param name="name">The provider name.</param>
    /// <param name="builder">The client builder.</param>
    public ClusterClientNatsStreamConfigurator(string name, IClientBuilder builder)
        : base(name, builder, static (services, key) => NatsQueueAdapterFactory.Create(services, key))
    {
        ConfigureDelegate(services =>
        {
            NatsStreamProviderServices.Add(services, name);
            services.AddSingleton<ILifecycleParticipant<IClusterClientLifecycle>>(
                provider => provider.GetRequiredKeyedService<NatsStreamProviderLifetime>(name));
        });
    }
}
