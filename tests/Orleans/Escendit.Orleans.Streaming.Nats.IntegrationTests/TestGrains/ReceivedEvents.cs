// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

/// <summary>
/// Records the events that <see cref="EventConsumerGrain"/> activations receive, and lets a test wait for them. One
/// instance is shared by every silo of a test cluster (the silos run in the test process), so the test sees every
/// delivery, whichever silo it happens on.
/// </summary>
/// <remarks>
/// Waiting completes a <see cref="TaskCompletionSource"/> when enough events have arrived: no polling and no delays.
/// The test's own cancellation token, which xUnit cancels when the test times out, bounds the wait.
/// </remarks>
public sealed class ReceivedEvents
{
    private readonly Lock _lock = new();
    private readonly Dictionary<string, List<ReceivedEvent>> _received = new(StringComparer.Ordinal);
    private readonly List<Waiter> _waiters = [];

    /// <summary>
    /// Records an event that a consumer received.
    /// </summary>
    /// <param name="received">The received event.</param>
    public void Add(ReceivedEvent received)
    {
        ArgumentNullException.ThrowIfNull(received);

        List<(TaskCompletionSource<IReadOnlyList<ReceivedEvent>> Completion, IReadOnlyList<ReceivedEvent> Events)> completed = [];
        lock (_lock)
        {
            if (!_received.TryGetValue(received.Consumer, out var events))
            {
                events = [];
                _received.Add(received.Consumer, events);
            }

            events.Add(received);
            foreach (var waiter in _waiters.Where(waiter => waiter.Consumer == received.Consumer && waiter.IsSatisfied(events)).ToList())
            {
                _waiters.Remove(waiter);
                completed.Add((waiter.Completion, [.. events]));
            }
        }

        foreach (var (completion, events) in completed)
        {
            completion.TrySetResult(events);
        }
    }

    /// <summary>
    /// Waits until a consumer has received at least a number of events.
    /// </summary>
    /// <param name="consumer">The primary key of the consumer grain.</param>
    /// <param name="count">The number of events.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The events the consumer has received, in the order it received them.</returns>
    public Task<IReadOnlyList<ReceivedEvent>> WaitForAsync(string consumer, int count, CancellationToken cancellationToken) =>
        WaitUntilAsync(consumer, events => events.Count >= count, cancellationToken);

    /// <summary>
    /// Waits until a consumer has received each of a set of events at least once. Unlike
    /// <see cref="WaitForAsync(string, int, CancellationToken)"/>, duplicates don't count towards the set, so it suits
    /// at-least-once delivery.
    /// </summary>
    /// <param name="consumer">The primary key of the consumer grain.</param>
    /// <param name="ids">The IDs of the events.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The events the consumer has received, in the order it received them, duplicates included.</returns>
    public Task<IReadOnlyList<ReceivedEvent>> WaitForIdsAsync(
        string consumer,
        IReadOnlyCollection<string> ids,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(ids);

        return WaitUntilAsync(
            consumer,
            events => ids.All(id => events.Any(received => received.CloudEvent.Id == id)),
            cancellationToken);
    }

    private async Task<IReadOnlyList<ReceivedEvent>> WaitUntilAsync(
        string consumer,
        Func<List<ReceivedEvent>, bool> isSatisfied,
        CancellationToken cancellationToken)
    {
        TaskCompletionSource<IReadOnlyList<ReceivedEvent>> completion;
        lock (_lock)
        {
            if (!_received.TryGetValue(consumer, out var events))
            {
                events = [];
            }

            if (isSatisfied(events))
            {
                return [.. events];
            }

            completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters.Add(new(consumer, isSatisfied, completion));
        }

        return await completion.Task.WaitAsync(cancellationToken);
    }

    private sealed record Waiter(
        string Consumer,
        Func<List<ReceivedEvent>, bool> IsSatisfied,
        TaskCompletionSource<IReadOnlyList<ReceivedEvent>> Completion);
}
