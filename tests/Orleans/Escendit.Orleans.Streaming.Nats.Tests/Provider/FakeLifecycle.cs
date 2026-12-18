// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using global::Orleans;
using global::Orleans.Runtime;

/// <summary>
/// A fake silo and client lifecycle: records the subscriptions, and starts or stops them on demand.
/// </summary>
internal sealed class FakeLifecycle : ISiloLifecycle, IClusterClientLifecycle
{
    private readonly List<Subscription> _subscriptions = [];

    /// <summary>
    /// Gets the subscriptions, in the order they were made.
    /// </summary>
    /// <value>The subscriptions.</value>
    public IReadOnlyList<Subscription> Subscriptions => _subscriptions;

    /// <inheritdoc />
    public int HighestCompletedStage { get; private set; }

    /// <inheritdoc />
    public int LowestStoppedStage { get; private set; }

    /// <inheritdoc />
    public IDisposable Subscribe(string observerName, int stage, ILifecycleObserver observer)
    {
        _subscriptions.Add(new(observerName, stage, observer));
        return new Unsubscriber();
    }

    /// <summary>
    /// Starts every subscription, from the lowest stage to the highest.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when every subscription started.</returns>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        foreach (var subscription in _subscriptions.OrderBy(subscription => subscription.Stage))
        {
            await subscription.Observer.OnStart(cancellationToken);
            HighestCompletedStage = subscription.Stage;
        }
    }

    /// <summary>
    /// Stops every subscription, from the highest stage to the lowest.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when every subscription stopped.</returns>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        foreach (var subscription in _subscriptions.OrderByDescending(subscription => subscription.Stage))
        {
            await subscription.Observer.OnStop(cancellationToken);
            LowestStoppedStage = subscription.Stage;
        }
    }

    /// <summary>
    /// A subscription to the lifecycle.
    /// </summary>
    /// <param name="ObserverName">The name of the observer.</param>
    /// <param name="Stage">The stage.</param>
    /// <param name="Observer">The observer.</param>
    internal sealed record Subscription(string ObserverName, int Stage, ILifecycleObserver Observer);

    /// <summary>
    /// Does nothing on dispose: the fake never removes a subscription.
    /// </summary>
    private sealed class Unsubscriber : IDisposable
    {
        /// <inheritdoc />
        public void Dispose()
        {
        }
    }
}
