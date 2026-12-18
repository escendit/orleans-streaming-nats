// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using global::Orleans;

/// <summary>
/// Consumes the CloudEvents of one stream with an explicit subscription, records every delivery attempt in
/// <see cref="ReceivedEvents"/>, and fails it. The primary key has the layout of <see cref="EventConsumerGrain"/>
/// (see <see cref="EventConsumerGrain.CreateKey"/>).
/// </summary>
[Alias("Escendit.Orleans.Streaming.Nats.IntegrationTests.IFailingConsumerGrain")]
public interface IFailingConsumerGrain : IGrainWithStringKey
{
    /// <summary>
    /// Subscribes the grain to its stream, unless it is already subscribed.
    /// </summary>
    /// <returns>A task that completes when the subscription is registered.</returns>
    [Alias("SubscribeAsync")]
    Task SubscribeAsync();
}
