// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.EndToEnd;

using System.Globalization;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Xunit;

/// <summary>
/// End-to-end tests of the order of delivery within a partition key, and of the spread of partition keys across
/// partitions.
/// </summary>
public sealed class OrderingAndPartitioningTests
{
    private const int Timeout = 60_000;
    private const int PartitionCount = 8;
    private const int AggregateCount = 16;
    private const int EventsPerAggregate = 3;

    private readonly NatsContainerFixture _nats;

    /// <summary>
    /// Initializes a new instance of the <see cref="OrderingAndPartitioningTests"/> class.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    public OrderingAndPartitioningTests(NatsContainerFixture nats)
    {
        _nats = nats;
    }

    /// <summary>
    /// Many events with one partition key arrive at the consumer in the order they were published.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task EventsWithOnePartitionKeyArriveInPublishOrder()
    {
        const int count = 50;
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        var published = Enumerable.Range(1, count)
            .Select(i => TestEvent.Placed(string.Create(CultureInfo.InvariantCulture, $"evt-{i:D4}"), "order-1"))
            .ToList();
        var consumer = await cluster.SubscribeAsync(published[0].StreamNamespace, published[0].StreamKey);

        await cluster.Producer.PublishAsync(published);

        var received = await cluster.WaitForAsync(consumer, count, cancellationToken);
        Assert.Equal(published.Select(e => e.Id), received.Select(e => e.CloudEvent.Id));
    }

    /// <summary>
    /// Events with many partition keys are stored on the subjects of the partitions their keys hash to, which spread
    /// across the partitions, and every consumer receives the events of its key in publish order.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task EventsWithManyPartitionKeysSpreadAcrossPartitions()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(
            _nats,
            cancellationToken,
            configure: options => options.PartitionCount = PartitionCount);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var published = CreateEventsOfManyAggregates();
        var expectedPartitions = published
            .Select(e => Fnv1aOracle.Partition(e.PartitionKey, PartitionCount))
            .ToHashSet();
        var consumers = new Dictionary<string, IEventConsumerGrain>(StringComparer.Ordinal);
        foreach (var testEvent in published.Take(AggregateCount))
        {
            consumers[testEvent.Subject] = await cluster.SubscribeAsync(testEvent.StreamNamespace, testEvent.StreamKey);
        }

        await cluster.Producer.PublishAsync(published);

        Assert.True(expectedPartitions.Count >= 4, "The aggregates must hash to several partitions.");
        var messages = await NatsTestStream.ReadAsync(jetStream, cluster.Names, published.Count, cancellationToken);
        Assert.Equal(expectedPartitions.Order(), GetStoredPartitions(messages, cluster.Names.SubjectPrefix).Order());
        foreach (var (aggregate, consumer) in consumers)
        {
            var received = await cluster.WaitForAsync(consumer, EventsPerAggregate, cancellationToken);
            Assert.Equal(
                published.Where(e => e.Subject == aggregate).Select(e => e.Id),
                received.Select(e => e.CloudEvent.Id));
        }
    }

    private static List<TestEvent> CreateEventsOfManyAggregates()
    {
        var aggregates = Enumerable.Range(1, AggregateCount)
            .Select(i => string.Create(CultureInfo.InvariantCulture, $"order-{i}"))
            .ToList();
        return Enumerable.Range(1, EventsPerAggregate)
            .SelectMany(round => aggregates.Select(aggregate =>
                TestEvent.Placed(string.Create(CultureInfo.InvariantCulture, $"evt-{aggregate}-{round}"), aggregate)))
            .ToList();
    }

    /// <summary>
    /// Checks that every message is stored on the subject of the partition its partition key hashes to.
    /// </summary>
    private static HashSet<int> GetStoredPartitions(IEnumerable<INatsJSMsg<byte[]>> messages, string subjectPrefix)
    {
        var partitions = new HashSet<int>();
        foreach (var message in messages)
        {
            var headers = Assert.IsType<NatsHeaders>(message.Headers);
            var partition = Fnv1aOracle.Partition(headers["ce-partitionkey"].ToString(), PartitionCount);
            Assert.StartsWith(
                string.Create(CultureInfo.InvariantCulture, $"{subjectPrefix}.{partition}."),
                message.Subject,
                StringComparison.Ordinal);
            partitions.Add(partition);
        }

        return partitions;
    }
}
