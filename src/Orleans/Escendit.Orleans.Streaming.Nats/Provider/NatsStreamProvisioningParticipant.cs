// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Escendit.Orleans.Streaming.Nats.Configuration;
using global::Orleans;
using global::Orleans.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NATS.Client.JetStream;

/// <summary>
/// Runs the <see cref="NatsStreamProvisioner"/> of a provider when the silo starts, so a silo whose streams are missing
/// or don't capture the provider's subjects doesn't start.
/// </summary>
/// <remarks>
/// <para>
/// The participant starts at <see cref="StartStage"/> (<see cref="ServiceLifecycleStage.AfterRuntimeGrainServices"/>).
/// That's before the stream provider initializes (<see cref="ServiceLifecycleStage.ApplicationServices"/>, the
/// default of <c>StreamLifecycleOptions.InitStage</c>) and before its receivers create or update the durable consumers
/// (<see cref="ServiceLifecycleStage.Active"/>), so the consumers are only created on streams that are usable.
/// </para>
/// <para>
/// Only silos register it: a client publishes, and doesn't need the permission to read or manage streams. The hosting
/// extensions register one participant per provider.
/// </para>
/// </remarks>
internal sealed class NatsStreamProvisioningParticipant : ILifecycleParticipant<ISiloLifecycle>
{
    /// <summary>
    /// The lifecycle stage at whose start the streams are verified or provisioned.
    /// </summary>
    internal const int StartStage = ServiceLifecycleStage.AfterRuntimeGrainServices;

    private readonly string _observerName;
    private readonly Func<NatsStreamProvisioner> _createProvisioner;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsStreamProvisioningParticipant"/> class.
    /// </summary>
    /// <param name="name">The provider name.</param>
    /// <param name="createProvisioner">Creates the provisioner. It's called when the lifecycle starts, so the
    /// services it resolves are resolved after the options were validated.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space only.</exception>
    public NatsStreamProvisioningParticipant(string name, Func<NatsStreamProvisioner> createProvisioner)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(createProvisioner);

        _observerName = $"{nameof(NatsStreamProvisioningParticipant)}-{name}";
        _createProvisioner = createProvisioner;
    }

    /// <summary>
    /// Creates the participant of a named provider from the services of the silo.
    /// </summary>
    /// <param name="services">The services.</param>
    /// <param name="name">The provider name.</param>
    /// <returns>The participant.</returns>
    /// <remarks>
    /// When the lifecycle starts, the provisioner gets the named <see cref="NatsStreamOptions"/> of the provider, a
    /// JetStream context on the provider's connection (<see cref="NatsQueueAdapterFactory.ResolveConnection"/>), and
    /// a logger.
    /// </remarks>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public static NatsStreamProvisioningParticipant Create(IServiceProvider services, string name)
    {
        ArgumentNullException.ThrowIfNull(services);

        return new(name, () => new NatsStreamProvisioner(
            name,
            services.GetRequiredService<IOptionsMonitor<NatsStreamOptions>>().Get(name),
            new NatsJetStreamStreamClient(new NatsJSContext(NatsQueueAdapterFactory.ResolveConnection(services, name))),
            services.GetRequiredService<ILogger<NatsStreamProvisioner>>()));
    }

    /// <inheritdoc />
    public void Participate(ISiloLifecycle lifecycle)
    {
        ArgumentNullException.ThrowIfNull(lifecycle);

        lifecycle.Subscribe(
            _observerName,
            StartStage,
            cancellationToken => _createProvisioner().EnsureStreamsAsync(cancellationToken),
            static _ => Task.CompletedTask);
    }
}
