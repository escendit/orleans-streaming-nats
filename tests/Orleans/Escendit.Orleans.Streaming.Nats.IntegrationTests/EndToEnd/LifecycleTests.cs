// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.EndToEnd;

using System.Globalization;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using global::Orleans.Configuration;
using global::Orleans.Hosting;
using global::Orleans.TestingHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NATS.Client.JetStream;
using Xunit;

/// <summary>
/// End-to-end tests of the lifecycle of silos and consumers: delivery to consumers on either of two silos, delivery
/// after a silo stops, delivery to a consumer after it is deactivated and reactivated, and delivery after the only
/// silo restarts.
/// </summary>
public sealed class LifecycleTests
{
    private const int Timeout = 60_000;
    private const short SiloCount = 2;

    /// <summary>
    /// The event ID Orleans' pulling agent logs a failed read with (<c>ErrorCode.PersistentStreamPullingAgent_12</c>).
    /// </summary>
    private const int PullingAgentReadErrorEventId = 103312;

    private static readonly TimeSpan PullingPeriod = TimeSpan.FromMilliseconds(1);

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

    /// <summary>
    /// When the only silo restarts in the middle of a stream, the durable consumers resume where they left off, and no
    /// event is lost: the events delivered before the restart but not acked yet, the events published while no silo
    /// runs, and the events published after the restart all reach their consumers at least once. Duplicates are
    /// allowed.
    /// </summary>
    /// <remarks>
    /// The consumers subscribe implicitly (<see cref="ImplicitEventConsumerGrain"/>): an explicit subscription lives in
    /// memory grain storage, which the restart clears. The events published while no silo runs go straight to
    /// JetStream, so only the durable consumers can deliver them.
    /// </remarks>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task DurableConsumersResumeWithoutLosingEventsAfterSiloRestarts()
    {
        const int partitionCount = 2;
        string[] aggregates = ["order-1", "order-2", "order-3"];
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        await NatsTestStream.CreateAsync(jetStream, names, cancellationToken);
        var received = new ReceivedEvents();
        Action<NatsStreamOptions> configure = options =>
        {
            options.PartitionCount = partitionCount;
            options.BackOff = [TimeSpan.FromSeconds(1)];
        };
        var beforeRestart = CreateRestartedEvents(aggregates, "before-a")
            .Concat(CreateRestartedEvents(aggregates, "before-b"))
            .ToList();
        var whileStopped = CreateRestartedEvents(aggregates, "stopped");
        var afterRestart = CreateRestartedEvents(aggregates, "after");

        var siloBeforeRestart = await PublishUntilFirstReceivedAsync(names, received, configure, beforeRestart, cancellationToken);
        await PublishToJetStreamAsync(jetStream, names, whileStopped, partitionCount, cancellationToken);
        await using var restarted = await NatsTestCluster.DeployAsync(
            _nats,
            names,
            cancellationToken,
            configure: configure,
            received: received);
        await restarted.Producer.PublishAsync(afterRestart);

        var published = beforeRestart.Concat(whileStopped).Concat(afterRestart).ToList();
        foreach (var aggregate in published.GroupBy(testEvent => ImplicitConsumerKey(names, testEvent)))
        {
            var expected = aggregate.Select(testEvent => testEvent.Id).ToHashSet(StringComparer.Ordinal);
            var events = await received.WaitForIdsAsync(aggregate.Key, expected, cancellationToken);
            Assert.Empty(expected.Except(events.Select(e => e.CloudEvent.Id!), StringComparer.Ordinal));
            Assert.Contains(events, e => e.Silo != siloBeforeRestart);
        }
    }

    /// <summary>
    /// A silo that stops gracefully while its pulling agents read doesn't log a read error: the pulling agent cancels
    /// a read in flight when it stops, and the receiver returns no messages instead of throwing the cancellation.
    /// </summary>
    /// <remarks>
    /// The pulling agents read every few milliseconds on several partitions, so reads are likely to be in flight when
    /// the silo stops. The unit tests of the receiver cover the cancellation of each read step deterministically.
    /// </remarks>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task StoppingSiloLogsNoPullingAgentReadErrors()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var provider = NatsTestNames.ForCurrentTest().Provider;
        using var logs = new LogRecorder();
        await using var cluster = await NatsTestCluster.StartAsync(
            _nats,
            cancellationToken,
            SiloCount,
            options => options.PartitionCount = 16,
            silo =>
            {
                silo.Services.AddSingleton<ILoggerProvider>(logs);
                silo.Services.Configure<StreamPullingAgentOptions>(
                    provider,
                    options => options.GetQueueMsgsTimerPeriod = PullingPeriod);
            });
        var published = TestEvent.Placed("evt-0001", "order-1");
        var consumer = await cluster.SubscribeAsync(published.StreamNamespace, published.StreamKey);
        await cluster.Producer.PublishAsync([published]);
        await cluster.WaitForAsync(consumer, 1, cancellationToken);

        await cluster.Cluster.StopSiloAsync(cluster.Cluster.Silos[1], cancellationToken);

        Assert.DoesNotContain(
            logs.Entries,
            entry => entry.Level == LogLevel.Error && entry.EventId.Id == PullingAgentReadErrorEventId);
    }

    /// <summary>
    /// Publishes events straight to JetStream, in binary content mode, on the subjects the provider would use.
    /// </summary>
    private static async Task PublishToJetStreamAsync(
        NatsJSContext jetStream,
        NatsTestNames names,
        IEnumerable<TestEvent> events,
        int partitionCount,
        CancellationToken cancellationToken)
    {
        foreach (var testEvent in events)
        {
            var ack = await jetStream.PublishAsync(
                names.SubjectOf(testEvent, partitionCount),
                TestCloudEvents.CreateBinaryModeBody(testEvent),
                headers: TestCloudEvents.CreateBinaryModeHeaders(testEvent),
                cancellationToken: cancellationToken);
            ack.EnsureSuccess();
        }
    }

    private static List<TestEvent> CreateRestartedEvents(IEnumerable<string> aggregates, string batch) =>
        aggregates
            .Select(aggregate => TestEvent.Restarted($"evt-{batch}-{aggregate}", aggregate))
            .ToList();

    private static string ImplicitConsumerKey(NatsTestNames names, TestEvent testEvent) =>
        EventConsumerGrain.CreateKey(names.Provider, testEvent.StreamNamespace, testEvent.StreamKey);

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

    /// <summary>
    /// Starts a cluster, publishes events through it, and stops it once the first event reaches its consumer, so the
    /// silo stops in the middle of the stream.
    /// </summary>
    /// <returns>The silo the first event was delivered on.</returns>
    private async Task<string> PublishUntilFirstReceivedAsync(
        NatsTestNames names,
        ReceivedEvents received,
        Action<NatsStreamOptions> configure,
        List<TestEvent> events,
        CancellationToken cancellationToken)
    {
        await using var cluster = await NatsTestCluster.DeployAsync(
            _nats,
            names,
            cancellationToken,
            configure: configure,
            received: received);
        await cluster.Producer.PublishAsync(events);
        var first = await received.WaitForAsync(ImplicitConsumerKey(names, events[0]), 1, cancellationToken);
        return first[0].Silo;
    }
}
