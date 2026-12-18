// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.EndToEnd;

using System.Globalization;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using global::Orleans.TestingHost;
using Xunit;

/// <summary>
/// End-to-end tests of the lifecycle of silos and consumers: delivery to consumers on either of two silos, delivery
/// after a silo stops, and delivery to a consumer after it is deactivated and reactivated.
/// </summary>
public sealed class LifecycleTests
{
    private const int Timeout = 60_000;
    private const short SiloCount = 2;

    private readonly NatsContainerFixture _nats;

    /// <summary>
    /// Initializes a new instance of the <see cref="LifecycleTests"/> class.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    public LifecycleTests(NatsContainerFixture nats)
    {
        _nats = nats;
    }

    /// <summary>
    /// Two consumers of one stream, one on each silo, both receive an event. Whichever silo pulls the stream's
    /// partition, one of the consumers runs on the other silo, so the event crosses silos.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ConsumersOnEverySiloReceiveEvent()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken, SiloCount);
        var published = TestEvent.Placed("evt-0001", "order-1");
        var first = await SubscribeOnSiloAsync(cluster, published, cluster.Cluster.Silos[0], "first");
        var second = await SubscribeOnSiloAsync(cluster, published, cluster.Cluster.Silos[1], "second");

        await cluster.Producer.PublishAsync([published]);

        Assert.NotEqual(await first.GetSiloAsync(), await second.GetSiloAsync());
        Assert.Equal(published.Id, Assert.Single(await cluster.WaitForAsync(first, 1, cancellationToken)).CloudEvent.Id);
        Assert.Equal(published.Id, Assert.Single(await cluster.WaitForAsync(second, 1, cancellationToken)).CloudEvent.Id);
    }

    /// <summary>
    /// After one of two silos stops, the remaining silo takes over the stopped silo's partitions, and events on every
    /// partition reach their consumers.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task EventsAreDeliveredAfterSiloStops()
    {
        const int partitionCount = 4;
        const int aggregateCount = 8;
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(
            _nats,
            cancellationToken,
            SiloCount,
            options => options.PartitionCount = partitionCount);
        var remaining = cluster.Cluster.Silos[0];
        var published = Enumerable.Range(1, aggregateCount)
            .Select(i => TestEvent.Placed(
                string.Create(CultureInfo.InvariantCulture, $"evt-{i:D4}"),
                string.Create(CultureInfo.InvariantCulture, $"order-{i}")))
            .ToList();

        // The silo stops before the consumers subscribe: the subscriptions live in memory grain storage, which loses
        // the state a stopped silo held.
        await cluster.Cluster.StopSiloAsync(cluster.Cluster.Silos[1], cancellationToken);
        var consumers = new List<IEventConsumerGrain>();
        foreach (var testEvent in published)
        {
            consumers.Add(await SubscribeOnSiloAsync(cluster, testEvent, remaining, string.Empty));
        }

        await cluster.Producer.PublishAsync(published);

        Assert.Equal(
            Enumerable.Range(0, partitionCount),
            published.Select(e => Fnv1aOracle.Partition(e.PartitionKey, partitionCount)).Distinct().Order());
        for (var i = 0; i < published.Count; i++)
        {
            var received = Assert.Single(await cluster.WaitForAsync(consumers[i], 1, cancellationToken));
            Assert.Equal(published[i].Id, received.CloudEvent.Id);
        }
    }

    /// <summary>
    /// A consumer that is deactivated after receiving an event is reactivated by the next event, resumes its
    /// subscription, and receives that event.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ConsumerReceivesEventsAfterDeactivationAndReactivation()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        var first = TestEvent.Placed("evt-0001", "order-1");
        var second = TestEvent.Placed("evt-0002", "order-1");
        var consumer = await cluster.SubscribeAsync(first.StreamNamespace, first.StreamKey);
        await cluster.Producer.PublishAsync([first]);
        await cluster.WaitForAsync(consumer, 1, cancellationToken);

        await cluster.Cluster.DeactivateAsync(consumer);
        await cluster.Producer.PublishAsync([second]);

        var received = await cluster.WaitForAsync(consumer, 2, cancellationToken);
        Assert.Equal([first.Id, second.Id], received.Select(e => e.CloudEvent.Id));
        Assert.NotEqual(received[0].ActivationId, received[1].ActivationId);
    }

    private static async Task<IEventConsumerGrain> SubscribeOnSiloAsync(
        NatsTestCluster cluster,
        TestEvent testEvent,
        InProcessSiloHandle silo,
        string suffix)
    {
        var target = silo.SiloAddress.ToString();
        var consumer = await cluster.SubscribeAsync(testEvent.StreamNamespace, testEvent.StreamKey, suffix);

        // Migrating an activation to the silo it already runs on never completes, so migrate only when needed.
        if (await consumer.GetSiloAsync() != target)
        {
            await cluster.Cluster.MigrateAsync(consumer, silo.SiloAddress);
        }

        Assert.Equal(target, await consumer.GetSiloAsync());
        return consumer;
    }
}
