// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using CloudNative.CloudEvents;
using global::Orleans;
using global::Orleans.Runtime;
using global::Orleans.Streams;

/// <summary>
/// Consumes the CloudEvents of one stream and records them in <see cref="ReceivedEvents"/>. A new activation resumes
/// the grain's subscriptions, so the grain keeps receiving after a deactivation.
/// </summary>
public sealed class EventConsumerGrain : Grain, IEventConsumerGrain, IAsyncObserver<CloudEvent>
{
    private const char KeySeparator = '|';

    private readonly ReceivedEvents _received;
    private IAsyncStream<CloudEvent>? _stream;

    /// <summary>
    /// Initializes a new instance of the <see cref="EventConsumerGrain"/> class.
    /// </summary>
    /// <param name="received">Records the received events.</param>
    public EventConsumerGrain(ReceivedEvents received)
    {
        _received = received;
    }

    private IAsyncStream<CloudEvent> Stream =>
        _stream ?? throw new InvalidOperationException("The grain isn't activated.");

    /// <summary>
    /// Creates the primary key of a consumer of a stream. A suffix tells apart several consumers of the same stream.
    /// </summary>
    /// <param name="provider">The name of the stream provider.</param>
    /// <param name="streamNamespace">The namespace of the stream.</param>
    /// <param name="streamKey">The key of the stream.</param>
    /// <param name="suffix">The suffix.</param>
    /// <returns>The primary key.</returns>
    public static string CreateKey(string provider, string streamNamespace, string streamKey, string suffix = "") =>
        string.Join(KeySeparator, provider, streamNamespace, streamKey, suffix);

    /// <inheritdoc />
    public override async Task OnActivateAsync(CancellationToken cancellationToken)
    {
        var parts = this.GetPrimaryKeyString().Split(KeySeparator);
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
    public Task<string> GetSiloAsync() => Task.FromResult(RuntimeIdentity);

    /// <inheritdoc />
    public Task OnNextAsync(CloudEvent item, StreamSequenceToken? token = null)
    {
        _received.Add(new(this.GetPrimaryKeyString(), item, GrainContext.ActivationId.ToString(), RuntimeIdentity));
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnCompletedAsync() => Task.CompletedTask;

    /// <inheritdoc />
    public Task OnErrorAsync(Exception ex) => Task.CompletedTask;
}
