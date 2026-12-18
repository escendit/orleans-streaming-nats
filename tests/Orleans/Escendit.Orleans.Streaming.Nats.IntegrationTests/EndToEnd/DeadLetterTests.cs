// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.EndToEnd;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using global::Orleans.Configuration;
using global::Orleans.Hosting;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Xunit;

/// <summary>
/// End-to-end tests of the dead-letter stream: a message that fails every delivery, and a message that can't be
/// decoded, end up there with the dead-letter headers, and stop being delivered.
/// </summary>
/// <remarks>
/// The provider runs with one partition, so every message goes through one durable consumer, in stream order, and
/// with short delays: three deliveries, and the pulling agent gives up on a delivery after one second.
/// <para>
/// The ack wait (<see cref="NatsStreamOptions.BackOff"/>) stays well above the time the pulling agent spends on a
/// failing delivery. The receiver keeps a delivery alive with in-progress acks only when Orleans polls it, after half
/// the ack wait; with an ack wait close to <see cref="MaxEventDeliveryTime"/>, a slow poll lets JetStream redeliver
/// the message while Orleans still retries the earlier delivery, so it's dead-lettered at delivery
/// <see cref="MaxDeliver"/> + 1.
/// </para>
/// </remarks>
public sealed class DeadLetterTests
{
    private const int Timeout = 60_000;
    private const int PartitionCount = 1;
    private const int MaxDeliver = 3;

    private const string ReasonHeader = "escendit-dlq-reason";
    private const string ConsumerHeader = "escendit-dlq-consumer";
    private const string DeliveredHeader = "escendit-dlq-delivered";
    private const string StreamSequenceHeader = "escendit-dlq-stream-seq";
    private const string MessageIdHeader = "Nats-Msg-Id";

    private static readonly TimeSpan MaxEventDeliveryTime = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan AckWait = TimeSpan.FromSeconds(3);

    private readonly NatsContainerFixture _nats;

    /// <summary>
    /// Initializes a new instance of the <see cref="DeadLetterTests"/> class.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    public DeadLetterTests(NatsContainerFixture nats)
    {
        _nats = nats;
    }

    /// <summary>
    /// An event whose consumer fails every delivery is delivered <see cref="NatsStreamOptions.MaxDeliver"/> times, then
    /// moved to the dead-letter stream with reason <c>delivery-failed</c>, its body, and its headers, and isn't
    /// delivered again.
    /// </summary>
    /// <remarks>
    /// "Not delivered again" is checked without waiting on the clock: once the dead letter is stored, a sentinel event
    /// behind it on the same durable consumer is delivered, and by then the failing consumer has seen no further
    /// delivery, and the durable consumer has no redelivered message pending. The provider terminates the message
    /// after moving it, so JetStream doesn't deliver it later either.
    /// </remarks>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task EventThatAlwaysFailsIsDeadLetteredAfterLastDelivery()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await StartAsync(cancellationToken);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var poison = TestEvent.Placed("evt-poison", "order-1");
        var sentinel = TestEvent.Placed("evt-sentinel", "order-2");
        var failing = cluster.Cluster.Client.GetGrain<IFailingConsumerGrain>(
            EventConsumerGrain.CreateKey(cluster.Names.Provider, poison.StreamNamespace, poison.StreamKey));
        await failing.SubscribeAsync();
        var sentinelConsumer = await cluster.SubscribeAsync(sentinel.StreamNamespace, sentinel.StreamKey);

        await cluster.Producer.PublishAsync([poison]);
        var deadLetter = Assert.Single(
            await NatsTestStream.ReadAsync(jetStream, cluster.Names.DeadLetterStream, 1, cancellationToken));
        await cluster.Producer.PublishAsync([sentinel]);
        await cluster.WaitForAsync(sentinelConsumer, 1, cancellationToken);

        var original = Assert.Single(await NatsTestStream.ReadAsync(jetStream, cluster.Names, 1, cancellationToken));
        Assert.Equal($"{cluster.Names.DeadLetterSubjectPrefix}.{cluster.Names.SubjectOf(poison, PartitionCount)}", deadLetter.Subject);
        Assert.Equal("delivery-failed", Header(deadLetter, ReasonHeader));
        Assert.Equal($"{cluster.Names.Provider}-0", Header(deadLetter, ConsumerHeader));
        Assert.Equal("3", Header(deadLetter, DeliveredHeader));
        Assert.Equal("1", Header(deadLetter, StreamSequenceHeader));
        Assert.Equal(poison.Id, Header(deadLetter, MessageIdHeader));
        Assert.Equal(original.Data, deadLetter.Data);
        var attempts = await cluster.Received.WaitForAsync(failing.GetPrimaryKeyString(), 1, cancellationToken);
        Assert.All(attempts, attempt => Assert.Equal(poison.Id, attempt.CloudEvent.Id));
        Assert.Equal(
            MaxDeliver,
            attempts.Select(attempt => (attempt.Token!.SequenceNumber, attempt.Token.EventIndex)).Distinct().Count());
        var deadLetterState = await NatsTestStream.GetStateAsync(jetStream, cluster.Names.DeadLetterStream, cancellationToken);
        Assert.Equal(1, deadLetterState.Messages);
        var consumer = await NatsTestStream.GetConsumerInfoAsync(
            jetStream,
            cluster.Names,
            $"{cluster.Names.Provider}-0",
            cancellationToken);
        Assert.Equal(0, consumer.NumRedelivered);
    }

    /// <summary>
    /// A message on the provider's subjects that isn't a CloudEvent is moved to the dead-letter stream at its first
    /// delivery, with reason <c>decode-failed</c>, its body, and its headers, and never reaches a consumer: the
    /// consumer of its stream receives only the event published after it, the dead-letter stream holds it once, and
    /// the durable consumer no longer has it pending: the provider terminated it, so JetStream never delivers it again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task UndecodableMessageIsDeadLetteredAndNeverReachesAConsumer()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await StartAsync(cancellationToken);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var sentinel = TestEvent.Placed("evt-sentinel", "order-1");
        var subject = cluster.Names.SubjectOf(sentinel, PartitionCount);
        var consumer = await cluster.SubscribeAsync(sentinel.StreamNamespace, sentinel.StreamKey);
        byte[] body = [0x00, 0x01, 0xfe, 0xff];
        var headers = new NatsHeaders
        {
            ["Content-Type"] = "application/octet-stream",
            ["x-test"] = "kept",
            [MessageIdHeader] = "msg-undecodable",
        };

        var ack = await jetStream.PublishAsync(subject, body, headers: headers, cancellationToken: cancellationToken);
        ack.EnsureSuccess();
        await cluster.Producer.PublishAsync([sentinel]);

        var received = Assert.Single(await cluster.WaitForAsync(consumer, 1, cancellationToken));
        Assert.Equal(sentinel.Id, received.CloudEvent.Id);
        var deadLetter = Assert.Single(
            await NatsTestStream.ReadAsync(jetStream, cluster.Names.DeadLetterStream, 1, cancellationToken));
        Assert.Equal($"{cluster.Names.DeadLetterSubjectPrefix}.{subject}", deadLetter.Subject);
        Assert.Equal("decode-failed", Header(deadLetter, ReasonHeader));
        Assert.Equal($"{cluster.Names.Provider}-0", Header(deadLetter, ConsumerHeader));
        Assert.Equal("1", Header(deadLetter, DeliveredHeader));
        Assert.Equal("1", Header(deadLetter, StreamSequenceHeader));
        Assert.Equal("kept", Header(deadLetter, "x-test"));
        Assert.Equal("msg-undecodable", Header(deadLetter, MessageIdHeader));
        Assert.Equal(body, deadLetter.Data);
        var deadLetterState = await NatsTestStream.GetStateAsync(jetStream, cluster.Names.DeadLetterStream, cancellationToken);
        Assert.Equal(1, deadLetterState.Messages);
        var consumerInfo = await NatsTestStream.GetConsumerInfoAsync(
            jetStream,
            cluster.Names,
            $"{cluster.Names.Provider}-0",
            cancellationToken);
        Assert.True(
            consumerInfo.AckFloor.StreamSeq >= 1,
            $"The undecodable message (stream sequence 1) is still pending; ack floor {consumerInfo.AckFloor.StreamSeq}.");
    }

    private static string? Header(INatsJSMsg<byte[]> message, string name) =>
        message.Headers is { } headers && headers.TryGetValue(name, out var values) ? values.ToString() : null;

    /// <summary>
    /// Starts a cluster with the short delays of these tests. The pulling agent options are named after the provider,
    /// which is named after the current test, like the streams <see cref="NatsTestCluster.StartAsync"/> creates.
    /// </summary>
    private Task<NatsTestCluster> StartAsync(CancellationToken cancellationToken)
    {
        var provider = NatsTestNames.ForCurrentTest().Provider;
        return NatsTestCluster.StartAsync(
            _nats,
            cancellationToken,
            configure: options =>
            {
                options.PartitionCount = PartitionCount;
                options.MaxDeliver = MaxDeliver;
                options.BackOff = [AckWait, AckWait];
            },
            configureSilo: silo => silo.Services.Configure<StreamPullingAgentOptions>(
                provider,
                options => options.MaxEventDeliveryTime = MaxEventDeliveryTime));
    }
}
