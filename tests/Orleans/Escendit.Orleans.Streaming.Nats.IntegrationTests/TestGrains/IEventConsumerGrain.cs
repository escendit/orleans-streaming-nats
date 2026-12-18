// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using global::Orleans;

/// <summary>
/// Consumes the CloudEvents of one stream with an explicit subscription and records them in
/// <see cref="ReceivedEvents"/>. The primary key names the provider and the stream (see
/// <see cref="EventConsumerGrain.CreateKey"/>), and also identifies the consumer's events in
/// <see cref="ReceivedEvents"/>.
/// </summary>
[Alias("Escendit.Orleans.Streaming.Nats.IntegrationTests.IEventConsumerGrain")]
public interface IEventConsumerGrain : IGrainWithStringKey
{
    /// <summary>
    /// Subscribes the grain to its stream, unless it is already subscribed.
    /// </summary>
    /// <returns>A task that completes when the subscription is registered.</returns>
    [Alias("SubscribeAsync")]
    Task SubscribeAsync();

    /// <summary>
    /// Gets the address of the silo the activation runs on.
    /// </summary>
    /// <returns>The silo address.</returns>
    [Alias("GetSiloAsync")]
    Task<string> GetSiloAsync();
}
