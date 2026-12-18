// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Orleans.Hosting;

/// <summary>
/// Configures a NATS JetStream stream provider on a client: the NATS options, the partitioning, and the persistent
/// stream options of Orleans (<see cref="IClusterClientPersistentStreamConfigurator"/>), such as the pub-sub type.
/// </summary>
/// <remarks>
/// A client only publishes: Orleans creates no pulling agents, and so no receivers, on a client.
/// </remarks>
public interface IClusterClientNatsStreamConfigurator : INatsStreamConfigurator, IClusterClientPersistentStreamConfigurator
{
}
