// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using CloudNative.CloudEvents;
using global::Orleans;
using global::Orleans.Runtime;
using global::Orleans.Streams;

/// <summary>
/// Consumes the CloudEvents of one stream, records every delivery attempt with its sequence token in
/// <see cref="ReceivedEvents"/>, and then throws, so every delivery fails. A new activation resumes the grain's
/// subscriptions.
/// </summary>
public sealed class FailingConsumerGrain : Grain, IFailingConsumerGrain, IAsyncObserver<CloudEvent>
{
    private readonly ReceivedEvents _received;
    private IAsyncStream<CloudEvent>? _stream;

    /// <summary>
    /// Initializes a new instance of the <see cref="FailingConsumerGrain"/> class.
    /// </summary>
    /// <param name="received">Records the delivery attempts.</param>
    public FailingConsumerGrain(ReceivedEvents received)
    {
        _received = received;
    }

    private IAsyncStream<CloudEvent> Stream =>
        _stream ?? throw new InvalidOperationException("The grain isn't activated.");

    /// <inheritdoc />
    public override async Task OnActivateAsync(CancellationToken cancellationToken)
    {
        var parts = this.GetPrimaryKeyString().Split('|');
        _stream = this.GetStreamProvider(parts[0]).GetStream<CloudEvent>(StreamId.Create(parts[1], parts[2]));
        foreach (var handle in await _stream.GetAllSubscriptionHandles())
        {
            await handle.ResumeAsync(this);
        }
    }

    /// <inheritdoc />
    public async Task SubscribeAsync()
    {
        if ((await Stream.GetAllSubscriptionHandles()).Count == 0)
        {
            await Stream.SubscribeAsync(this);
        }
    }

    /// <inheritdoc />
    public Task OnNextAsync(CloudEvent item, StreamSequenceToken? token = null)
    {
        ArgumentNullException.ThrowIfNull(item);

        _received.Add(new(this.GetPrimaryKeyString(), item, GrainContext.ActivationId.ToString(), RuntimeIdentity, token));
        throw new InvalidOperationException($"The consumer fails every delivery, including event '{item.Id}'.");
    }

    /// <inheritdoc />
    public Task OnCompletedAsync() => Task.CompletedTask;

    /// <inheritdoc />
    public Task OnErrorAsync(Exception ex) => Task.CompletedTask;
}
