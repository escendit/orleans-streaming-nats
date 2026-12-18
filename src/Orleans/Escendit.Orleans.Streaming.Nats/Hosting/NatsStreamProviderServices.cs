// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Hosting;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using NATS.Client.Core;

/// <summary>
/// Registers the services a NATS stream provider needs on a silo and on a client: the validated options, and the
/// provider's lifetime.
/// </summary>
internal static class NatsStreamProviderServices
{
    /// <summary>
    /// Registers the services of a provider.
    /// </summary>
    /// <param name="services">The services.</param>
    /// <param name="name">The provider name.</param>
    /// <remarks>
    /// <para>
    /// The <see cref="NatsStreamOptions.ConsumerPrefix"/> of the provider defaults to the provider name, so providers on
    /// the same stream don't share durable consumers. It's registered before the caller's configuration, which can
    /// replace it.
    /// </para>
    /// <para>
    /// The named <see cref="NatsStreamOptions"/> are validated when the host starts, by
    /// <see cref="NatsStreamOptionsValidator"/>, and by a check that an <see cref="INatsConnection"/> is registered,
    /// keyed by the provider name or unkeyed. The check looks at the registrations only; it doesn't create the
    /// connection.
    /// </para>
    /// <para>
    /// The <see cref="NatsStreamProviderLifetime"/> of the provider is registered keyed by the provider name. The
    /// caller makes it a participant of the silo or client lifecycle.
    /// </para>
    /// </remarks>
    public static void Add(IServiceCollection services, string name)
    {
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<NatsStreamOptions>, NatsStreamOptionsValidator>());
        services.AddOptions<NatsStreamOptions>(name)
            .Configure(options => options.ConsumerPrefix = name)
            .Validate<IServiceProviderIsKeyedService>(
                (_, registrations) => registrations.IsKeyedService(typeof(INatsConnection), name)
                    || registrations.IsService(typeof(INatsConnection)),
                $"NATS stream provider '{name}': no {nameof(INatsConnection)} is registered (keyed by '{name}' or unkeyed).")
            .ValidateOnStart();
        services.AddKeyedSingleton(name, static (_, key) => new NatsStreamProviderLifetime((string)key!));
    }
}
