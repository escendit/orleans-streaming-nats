// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

[assembly: Xunit.AssemblyFixture(typeof(Escendit.Orleans.Streaming.Nats.IntegrationTests.NatsContainerFixture))]

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using NATS.Client.Core;
using Testcontainers.Nats;
using Xunit;

/// <summary>
/// Runs one NATS server with JetStream in Docker for every test of the assembly. Tests isolate themselves with their
/// own JetStream streams and subjects (see <see cref="NatsTestNames"/>), so they can share the server and run in
/// parallel.
/// </summary>
public sealed class NatsContainerFixture : IAsyncLifetime
{
    /// <summary>
    /// The NATS server image, pinned by the digest of its multi-platform image index.
    /// </summary>
    internal const string Image =
        "docker.io/library/nats:2.12.15-alpine@sha256:b270f5e2428354c0335612694d7dd2fb588148e567a5757fdff325ef9c9332e6";

    private readonly NatsContainer _container = new NatsBuilder(Image).Build();

    /// <summary>
    /// Gets the connection string of the NATS server.
    /// </summary>
    /// <value>The server URL, for example <c>nats://127.0.0.1:32768</c>.</value>
    public string ConnectionString => _container.GetConnectionString();

    /// <summary>
    /// Creates a connection to the NATS server. The caller disposes it.
    /// </summary>
    /// <returns>The connection.</returns>
    public NatsConnection Connect() => new(new NatsOpts { Url = ConnectionString });

    /// <inheritdoc />
    public async ValueTask InitializeAsync() => await _container.StartAsync(TestContext.Current.CancellationToken);

    /// <inheritdoc />
    public ValueTask DisposeAsync() => _container.DisposeAsync();
}
