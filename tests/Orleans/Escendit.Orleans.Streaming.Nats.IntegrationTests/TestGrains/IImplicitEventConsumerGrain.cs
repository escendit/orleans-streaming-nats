// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using global::Orleans;

/// <summary>
/// Consumes the CloudEvents of a stream in <see cref="TestEvent.RestartedNamespace"/> with an implicit subscription,
/// and records them in <see cref="ReceivedEvents"/>. Orleans activates it for the first event of its stream, so tests
/// don't subscribe it. The primary key is the key of the stream.
/// </summary>
[Alias("Escendit.Orleans.Streaming.Nats.IntegrationTests.IImplicitEventConsumerGrain")]
public interface IImplicitEventConsumerGrain : IGrainWithStringKey
{
    /// <summary>
    /// Gets the address of the silo the activation runs on.
    /// </summary>
    /// <returns>The silo address.</returns>
    [Alias("GetSiloAsync")]
    Task<string> GetSiloAsync();
}
