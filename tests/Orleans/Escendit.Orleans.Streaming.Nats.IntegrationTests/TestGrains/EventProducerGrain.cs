// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using CloudNative.CloudEvents;
using global::Orleans;
using global::Orleans.Runtime;

/// <summary>
/// Publishes CloudEvents through the NATS stream provider named by its primary key.
/// </summary>
public sealed class EventProducerGrain : Grain, IEventProducerGrain
{
    /// <inheritdoc />
    public async Task PublishAsync(IReadOnlyList<TestEvent> events)
    {
        ArgumentNullException.ThrowIfNull(events);

        foreach (var testEvent in events)
        {
            await PublishToAsync(testEvent.StreamNamespace, testEvent.StreamKey, testEvent);
        }
    }

    /// <inheritdoc />
    public Task PublishToAsync(string streamNamespace, string streamKey, TestEvent testEvent)
    {
        var stream = this.GetStreamProvider(this.GetPrimaryKeyString())
            .GetStream<CloudEvent>(StreamId.Create(streamNamespace, streamKey));

        return stream.OnNextAsync(TestCloudEvents.Create(testEvent));
    }
}
