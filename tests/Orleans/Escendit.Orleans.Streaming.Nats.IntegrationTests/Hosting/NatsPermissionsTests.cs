// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.Hosting;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using global::Orleans.Configuration;
using global::Orleans.Hosting;
using global::Orleans.Runtime;
using global::Orleans.TestingHost;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

/// <summary>
/// Tests that the NATS permissions the README suggests (<c>Hosting/nats-permissions.conf</c>) are enough for a silo and
/// a cluster client: the provider works as these users, and the server reports no permission violation.
/// </summary>
/// <remarks>
/// Each test starts its own NATS server, so it can use the provider's default names (<see cref="NatsTestNames.Defaults"/>),
/// the names the suggested permissions are written for.
/// </remarks>
public sealed class NatsPermissionsTests
{
    private const int Timeout = 120_000;
    private const string PermissionsViolation = "Permissions Violation";

    /// <summary>
    /// The duplicate window the provider sets on the streams it provisions: the default of
    /// <see cref="NatsStreamOptions.DuplicateWindow"/>.
    /// </summary>
    private static readonly TimeSpan ProvisionedDuplicateWindow = TimeSpan.FromMinutes(2);

    /// <summary>
    /// A silo whose streams already exist and a client, both with the suggested permissions, verify the streams,
    /// publish, and consume: the client's events reach the consumer grain, also after the grain was deactivated, and
    /// neither connection gets a permission violation.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloAndClientWorkWithTheSuggestedPermissions()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var server = await NatsPermissionsServer.StartAsync(cancellationToken);
        await CreateStreamsAsync(server, cancellationToken);
        var errors = new NatsServerErrors();
        await using var cluster = await DeployAsync(
            server,
            NatsPermissionsServer.Silo,
            errors,
            cancellationToken,
            configureClient: client =>
            {
                client.Services.AddSingleton<INatsConnection>(
                    _ => errors.Attach(server.Connect(NatsPermissionsServer.Client)));
                client.AddNatsStreams(NatsTestNames.Defaults.Provider);
            });
        var first = TestEvent.Placed("evt-0001", "order-1");
        var second = TestEvent.Placed("evt-0002", "order-1");
        var consumer = await cluster.SubscribeAsync(first.StreamNamespace, first.StreamKey);

        await PublishFromClientAsync(cluster, first);
        await cluster.WaitForAsync(consumer, 1, cancellationToken);
        await cluster.Cluster.DeactivateAsync(consumer);
        await PublishFromClientAsync(cluster, second);

        var received = await cluster.WaitForAsync(consumer, 2, cancellationToken);
        Assert.Equal([first.Id, second.Id], received.Select(e => e.CloudEvent.Id));
        Assert.Empty(errors.All);
    }

    /// <summary>
    /// A silo with the suggested provisioning permissions creates the missing streams at startup, and publishes and
    /// consumes on them without a permission violation.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ProvisioningSiloWorksWithTheSuggestedPermissions()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var server = await NatsPermissionsServer.StartAsync(cancellationToken);
        var errors = new NatsServerErrors();
        await using var cluster = await DeployAsync(
            server,
            NatsPermissionsServer.ProvisioningSilo,
            errors,
            cancellationToken,
            configure: options => options.ProvisionStreams = true);
        var placed = TestEvent.Placed("evt-0001", "order-1");
        var consumer = await cluster.SubscribeAsync(placed.StreamNamespace, placed.StreamKey);

        await cluster.Producer.PublishAsync([placed]);

        var received = Assert.Single(await cluster.WaitForAsync(consumer, 1, cancellationToken));
        Assert.Equal(placed.Id, received.CloudEvent.Id);
        await using var admin = server.Connect(NatsPermissionsServer.Admin);
        var jetStream = new NatsJSContext(admin);
        Assert.Equal(1, (await NatsTestStream.GetStateAsync(jetStream, NatsTestNames.Defaults, cancellationToken)).Messages);
        Assert.Equal(
            0,
            (await NatsTestStream.GetStateAsync(jetStream, NatsTestNames.Defaults.DeadLetterStream, cancellationToken)).Messages);
        Assert.Empty(errors.All);
    }

    /// <summary>
    /// A silo with the suggested provisioning permissions merges existing streams whose duplicate window differs from
    /// its own: it updates them, without a permission violation.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ProvisioningSiloUpdatesStreamsWithTheSuggestedPermissions()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var server = await NatsPermissionsServer.StartAsync(cancellationToken);
        await using var admin = server.Connect(NatsPermissionsServer.Admin);
        var jetStream = new NatsJSContext(admin);
        var names = NatsTestNames.Defaults;
        await CreateFileStreamAsync(jetStream, names.Stream, names.SubjectPrefix, cancellationToken);
        await CreateFileStreamAsync(jetStream, names.DeadLetterStream, names.DeadLetterSubjectPrefix, cancellationToken);
        var errors = new NatsServerErrors();

        await using var cluster = await DeployAsync(
            server,
            NatsPermissionsServer.ProvisioningSilo,
            errors,
            cancellationToken,
            configure: options => options.ProvisionStreams = true);

        var stream = await jetStream.GetStreamAsync(names.Stream, cancellationToken: cancellationToken);
        var deadLetterStream = await jetStream.GetStreamAsync(names.DeadLetterStream, cancellationToken: cancellationToken);
        Assert.Equal(ProvisionedDuplicateWindow, stream.Info.Config.DuplicateWindow);
        Assert.Equal(ProvisionedDuplicateWindow, deadLetterStream.Info.Config.DuplicateWindow);
        Assert.Empty(errors.All);
    }

    /// <summary>
    /// A silo with the suggested permissions moves an event that fails every delivery to the dead-letter stream, and
    /// terminates it, without a permission violation.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloDeadLettersWithTheSuggestedPermissions()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var server = await NatsPermissionsServer.StartAsync(cancellationToken);
        await CreateStreamsAsync(server, cancellationToken);
        var errors = new NatsServerErrors();
        var provider = NatsTestNames.Defaults.Provider;
        await using var cluster = await DeployAsync(
            server,
            NatsPermissionsServer.Silo,
            errors,
            cancellationToken,
            configure: options =>
            {
                options.PartitionCount = 1;
                options.MaxDeliver = 2;
                options.BackOff = [TimeSpan.FromSeconds(3)];
            },
            configureSilo: silo => silo.Services.Configure<StreamPullingAgentOptions>(
                provider,
                options => options.MaxEventDeliveryTime = TimeSpan.FromSeconds(1)));
        var poison = TestEvent.Placed("evt-poison", "order-1");
        var sentinel = TestEvent.Placed("evt-sentinel", "order-2");
        var failing = cluster.Cluster.Client.GetGrain<IFailingConsumerGrain>(
            EventConsumerGrain.CreateKey(provider, poison.StreamNamespace, poison.StreamKey));
        await failing.SubscribeAsync();
        var sentinelConsumer = await cluster.SubscribeAsync(sentinel.StreamNamespace, sentinel.StreamKey);
        await using var admin = server.Connect(NatsPermissionsServer.Admin);
        var jetStream = new NatsJSContext(admin);

        await cluster.Producer.PublishAsync([poison]);
        var deadLetter = Assert.Single(
            await NatsTestStream.ReadAsync(jetStream, NatsTestNames.Defaults.DeadLetterStream, 1, cancellationToken));
        await cluster.Producer.PublishAsync([sentinel]);
        await cluster.WaitForAsync(sentinelConsumer, 1, cancellationToken);

        Assert.Equal(poison.Id, deadLetter.Headers?["Nats-Msg-Id"].ToString());
        var consumer = await NatsTestStream.GetConsumerInfoAsync(
            jetStream,
            NatsTestNames.Defaults,
            $"{provider}-0",
            cancellationToken);
        Assert.Equal(0, consumer.NumRedelivered);
        Assert.Empty(errors.All);
    }

    /// <summary>
    /// The client's permissions only allow publishing: the server refuses a consumer that a client tries to create.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ClientPermissionsDoNotAllowCreatingConsumers()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var server = await NatsPermissionsServer.StartAsync(cancellationToken);
        await CreateStreamsAsync(server, cancellationToken);
        var errors = new NatsServerErrors();
        await using var client = errors.Attach(server.Connect(NatsPermissionsServer.Client));
        await client.ConnectAsync();
        using var request = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        var create = new NatsJSContext(client).CreateOrUpdateConsumerAsync(
            NatsTestNames.Defaults.Stream,
            new ConsumerConfig("nats-0"),
            request.Token);
        var violation = await errors.WaitForAsync(PermissionsViolation, cancellationToken);
        await request.CancelAsync();

        Assert.Contains("$JS.API.CONSUMER.CREATE.EVENTS", violation, StringComparison.Ordinal);
        await Assert.ThrowsAnyAsync<Exception>(async () => await create);
    }

    /// <summary>
    /// Creates a stream the provider can merge, on file storage with limits retention, but with a duplicate window
    /// other than the provider's.
    /// </summary>
    private static async Task CreateFileStreamAsync(
        NatsJSContext jetStream,
        string streamName,
        string subjectPrefix,
        CancellationToken cancellationToken) =>
        await jetStream.CreateStreamAsync(
            new StreamConfig(streamName, [$"{subjectPrefix}.>"])
            {
                Storage = StreamConfigStorage.File,
                Retention = StreamConfigRetention.Limits,
                DuplicateWindow = ProvisionedDuplicateWindow / 2,
            },
            cancellationToken);

    private static async Task CreateStreamsAsync(NatsPermissionsServer server, CancellationToken cancellationToken)
    {
        await using var admin = server.Connect(NatsPermissionsServer.Admin);
        await NatsTestStream.CreateAsync(new NatsJSContext(admin), NatsTestNames.Defaults, cancellationToken);
    }

    private static Task PublishFromClientAsync(NatsTestCluster cluster, TestEvent testEvent) =>
        cluster.Cluster.Client.GetStreamProvider(NatsTestNames.Defaults.Provider)
            .GetStream<CloudEvent>(StreamId.Create(testEvent.StreamNamespace, testEvent.StreamKey))
            .OnNextAsync(TestCloudEvents.Create(testEvent));

    private static Task<NatsTestCluster> DeployAsync(
        NatsPermissionsServer server,
        string siloUser,
        NatsServerErrors errors,
        CancellationToken cancellationToken,
        Action<NatsStreamOptions>? configure = null,
        Action<ISiloBuilder>? configureSilo = null,
        Action<IClientBuilder>? configureClient = null)
    {
        var received = new ReceivedEvents();
        var builder = NatsTestCluster.CreateBuilder(
            () => errors.Attach(server.Connect(siloUser)),
            NatsTestNames.Defaults,
            received,
            configure: configure,
            configureSilo: configureSilo);
        if (configureClient is not null)
        {
            builder.ConfigureClient(configureClient);
        }

        return NatsTestCluster.DeployAsync(builder, NatsTestNames.Defaults, received, cancellationToken);
    }
}
