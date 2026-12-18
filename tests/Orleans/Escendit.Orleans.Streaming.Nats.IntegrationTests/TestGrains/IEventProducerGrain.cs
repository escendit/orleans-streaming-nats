// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using global::Orleans;

/// <summary>
/// Publishes CloudEvents through a NATS stream provider. The primary key is the name of the provider.
/// </summary>
[Alias("Escendit.Orleans.Streaming.Nats.IntegrationTests.IEventProducerGrain")]
public interface IEventProducerGrain : IGrainWithStringKey
{
    /// <summary>
    /// Publishes events one after another to the stream each of them maps to.
    /// </summary>
    /// <param name="events">The events.</param>
    /// <returns>A task that completes when every event has been published.</returns>
    [Alias("PublishAsync")]
    Task PublishAsync(IReadOnlyList<TestEvent> events);

    /// <summary>
    /// Publishes an event to an explicit stream, which may differ from the stream the event maps to.
    /// </summary>
    /// <param name="streamNamespace">The namespace of the target stream.</param>
    /// <param name="streamKey">The key of the target stream.</param>
    /// <param name="testEvent">The event.</param>
    /// <returns>A task that completes when the event has been published.</returns>
    [Alias("PublishToAsync")]
    Task PublishToAsync(string streamNamespace, string streamKey, TestEvent testEvent);
}
