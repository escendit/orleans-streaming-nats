// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Hosting;

/// <summary>
/// Records that a silo has a NATS stream provider, so that checks across providers can find them all.
/// </summary>
/// <param name="Name">The provider name.</param>
internal sealed record NatsStreamProviderRegistration(string Name);
