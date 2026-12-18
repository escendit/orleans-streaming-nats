// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Hosting;

using global::Orleans.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// A fake <see cref="IClientBuilder"/>: a service collection and an empty configuration, without a host.
/// </summary>
internal sealed class FakeClientBuilder : IClientBuilder
{
    /// <inheritdoc />
    public IServiceCollection Services { get; } = new ServiceCollection();

    /// <inheritdoc />
    public IConfiguration Configuration { get; } = new ConfigurationBuilder().Build();
}
