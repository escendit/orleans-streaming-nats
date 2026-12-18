// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using CloudNative.CloudEvents;
using global::Orleans;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using global::Orleans.Streams.Core;

/// <summary>
/// Consumes the CloudEvents of a stream in <see cref="TestEvent.RestartedNamespace"/> with an implicit subscription,
/// and records them in <see cref="ReceivedEvents"/> under the key <see cref="EventConsumerGrain.CreateKey"/> builds
/// from the provider and the stream.
/// </summary>
/// <remarks>
/// Orleans resolves an implicit subscription when it delivers an event, so the subscription needs no pub-sub state:
/// it survives a restart of every silo, unlike the explicit subscription of <see cref="EventConsumerGrain"/>, which
/// lives in memory grain storage.
/// </remarks>
[ImplicitStreamSubscription(TestEvent.RestartedNamespace)]
public sealed class ImplicitEventConsumerGrain :
    Grain,
    IImplicitEventConsumerGrain,
    IStreamSubscriptionObserver,
    IAsyncObserver<CloudEvent>
{
    private readonly ReceivedEvents _received;
    private string? _key;

    /// <summary>
    /// Initializes a new instance of the <see cref="ImplicitEventConsumerGrain"/> class.
    /// </summary>
    /// <param name="received">Records the received events.</param>
    public ImplicitEventConsumerGrain(ReceivedEvents received)
    {
        _received = received;
    }

    /// <inheritdoc />
    public async Task OnSubscribed(IStreamSubscriptionHandleFactory handleFactory)
    {
        ArgumentNullException.ThrowIfNull(handleFactory);

        var streamId = handleFactory.StreamId;
        _key = EventConsumerGrain.CreateKey(handleFactory.ProviderName, streamId.GetNamespace()!, streamId.GetKeyAsString());
        await handleFactory.Create<CloudEvent>().ResumeAsync(this);
    }

    /// <inheritdoc />
    public Task<string> GetSiloAsync() => Task.FromResult(RuntimeIdentity);

    /// <inheritdoc />
    public Task OnNextAsync(CloudEvent item, StreamSequenceToken? token = null)
    {
        var key = _key ?? throw new InvalidOperationException("The grain isn't subscribed.");
        _received.Add(new(key, item, GrainContext.ActivationId.ToString(), RuntimeIdentity, token));
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnCompletedAsync() => Task.CompletedTask;

    /// <inheritdoc />
    public Task OnErrorAsync(Exception ex) => Task.CompletedTask;
}
