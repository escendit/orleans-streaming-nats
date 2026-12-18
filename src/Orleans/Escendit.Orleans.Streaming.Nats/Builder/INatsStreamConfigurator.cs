// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Orleans.Hosting;

/// <summary>
/// Configures a NATS JetStream stream provider, on a silo or a client.
/// </summary>
/// <remarks>
/// The extensions in <see cref="NatsStreamConfiguratorExtensions"/> configure the options every provider has: the NATS
/// options and the partitioning.
/// </remarks>
public interface INatsStreamConfigurator : INamedServiceConfigurator
{
}
