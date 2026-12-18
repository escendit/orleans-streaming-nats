// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Orleans.Hosting;

/// <summary>
/// Configures a NATS JetStream stream provider on a silo: the NATS options, the partitioning, the queue cache, and the
/// persistent stream options of Orleans (<see cref="ISiloPersistentStreamConfigurator"/>), such as the pub-sub type,
/// the pulling agents, and the queue balancer.
/// </summary>
public interface ISiloNatsStreamConfigurator : INatsStreamConfigurator, ISiloPersistentStreamConfigurator
{
}
