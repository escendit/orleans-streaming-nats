// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Builder;

using Escendit.Orleans.Streaming.Nats.Hosting;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans;
using global::Orleans.Configuration;
using global::Orleans.Hosting;
using global::Orleans.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

/// <summary>
/// Configures a NATS JetStream stream provider on a silo: registers the queue adapter factory, the validated options,
/// the provider's lifetime, the validation of the queue cache options, the check that no two providers share
/// durable consumers (<see cref="NatsConsumerConflictValidator"/>), and the verification or provisioning of the
/// provider's streams at startup (<see cref="NatsStreamProvisioningParticipant"/>).
/// </summary>
internal sealed class SiloNatsStreamConfigurator : SiloPersistentStreamConfigurator, ISiloNatsStreamConfigurator
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SiloNatsStreamConfigurator"/> class.
    /// </summary>
    /// <param name="name">The provider name.</param>
    /// <param name="configureServices">Adds a service registration to the silo.</param>
    public SiloNatsStreamConfigurator(string name, Action<Action<IServiceCollection>> configureServices)
        : base(name, configureServices, static (services, key) => NatsQueueAdapterFactory.Create(services, key))
    {
        ConfigureDelegate(services =>
        {
            NatsStreamProviderServices.Add(services, name);
            services.AddSingleton<ILifecycleParticipant<ISiloLifecycle>>(
                provider => provider.GetRequiredKeyedService<NatsStreamProviderLifetime>(name));
            services.AddSingleton<ILifecycleParticipant<ISiloLifecycle>>(
                provider => NatsStreamProvisioningParticipant.Create(provider, name));
            services.AddSingleton(provider => SimpleQueueCacheOptionsValidator.Create(provider, name));
            services.AddSingleton(new NatsStreamProviderRegistration(name));
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IConfigurationValidator, NatsConsumerConflictValidator>());
        });
    }
}
