// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using global::Orleans;
using global::Orleans.Runtime;

/// <summary>
/// The lifetime of a NATS stream provider: a token that is cancelled late in the shutdown of the silo or the client,
/// and that the queue adapter passes to every publish.
/// </summary>
/// <remarks>
/// <para>
/// The token is cancelled when the lifecycle stops <see cref="StopStage"/>
/// (<see cref="ServiceLifecycleStage.RuntimeGrainServices"/>). Stages stop from the highest to the lowest, so that is
/// after the stream provider's pulling agents (<see cref="ServiceLifecycleStage.Active"/>), grain deactivation
/// (<see cref="ServiceLifecycleStage.GrainDeactivation"/>), and the application services
/// (<see cref="ServiceLifecycleStage.ApplicationServices"/>) have stopped. A grain can still publish while it
/// deactivates; a publish still awaited after that is cancelled.
/// </para>
/// <para>
/// The hosting extensions register one lifetime per provider, keyed by the provider name.
/// </para>
/// </remarks>
internal sealed class NatsStreamProviderLifetime
    : ILifecycleParticipant<ISiloLifecycle>, ILifecycleParticipant<IClusterClientLifecycle>, IDisposable
{
    /// <summary>
    /// The lifecycle stage whose stop cancels the token.
    /// </summary>
    internal const int StopStage = ServiceLifecycleStage.RuntimeGrainServices;

    private readonly CancellationTokenSource _cancellation = new();
    private readonly string _observerName;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsStreamProviderLifetime"/> class.
    /// </summary>
    /// <param name="name">The provider name.</param>
    /// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space only.</exception>
    public NatsStreamProviderLifetime(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        _observerName = $"{nameof(NatsStreamProviderLifetime)}-{name}";
        Token = _cancellation.Token;
    }

    /// <summary>
    /// Gets the token that is cancelled when the provider shuts down.
    /// </summary>
    /// <value>The lifetime token. It can still be read after the lifetime is disposed.</value>
    public CancellationToken Token { get; }

    /// <inheritdoc />
    public void Participate(ISiloLifecycle lifecycle) => Subscribe(lifecycle);

    /// <inheritdoc />
    public void Participate(IClusterClientLifecycle lifecycle) => Subscribe(lifecycle);

    /// <inheritdoc />
    public void Dispose() => _cancellation.Dispose();

    private void Subscribe(ILifecycleObservable lifecycle)
    {
        ArgumentNullException.ThrowIfNull(lifecycle);

        lifecycle.Subscribe(_observerName, StopStage, static _ => Task.CompletedTask, _ => _cancellation.CancelAsync());
    }
}
