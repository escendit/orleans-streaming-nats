// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.EndToEnd;

using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using NATS.Client.JetStream;
using Xunit;

/// <summary>
/// End-to-end tests of events the provider rejects: the publish fails, and nothing reaches JetStream.
/// </summary>
public sealed class RejectionTests
{
    private const int Timeout = 60_000;

    private readonly NatsContainerFixture _nats;

    /// <summary>
    /// Initializes a new instance of the <see cref="RejectionTests"/> class.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    public RejectionTests(NatsContainerFixture nats)
    {
        _nats = nats;
    }

    /// <summary>
    /// An event whose organization differs from the organization in the key of the target stream is rejected with
    /// <see cref="OrganizationMismatchException"/>, and the stream stays empty.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task OrganizationMismatchStoresNothing()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var published = TestEvent.Placed("evt-0001", "order-1", organization: "org-b");

        var exception = await Assert.ThrowsAnyAsync<Exception>(
            () => cluster.Producer.PublishToAsync(published.StreamNamespace, "org-a/order-1", published));

        Assert.NotNull(Exceptions.Find<OrganizationMismatchException>(exception));
        var state = await NatsTestStream.GetStateAsync(jetStream, cluster.Names, cancellationToken);
        Assert.Equal(0, state.Messages);
    }

    /// <summary>
    /// An event that maps to a stream other than the target stream is rejected with
    /// <see cref="StreamMappingMismatchException"/>, and the stream stays empty.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task MappingMismatchStoresNothing()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var published = TestEvent.Placed("evt-0001", "order-1");

        var exception = await Assert.ThrowsAnyAsync<Exception>(
            () => cluster.Producer.PublishToAsync("sales.order.shipped.v1", published.StreamKey, published));

        Assert.NotNull(Exceptions.Find<StreamMappingMismatchException>(exception));
        var state = await NatsTestStream.GetStateAsync(jetStream, cluster.Names, cancellationToken);
        Assert.Equal(0, state.Messages);
    }
}
