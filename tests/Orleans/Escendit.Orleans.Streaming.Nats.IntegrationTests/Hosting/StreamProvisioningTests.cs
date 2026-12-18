// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.Hosting;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using global::Orleans.Hosting;
using global::Orleans.Runtime;
using global::Orleans.TestingHost;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

/// <summary>
/// Tests of how a silo treats the JetStream streams at startup.
/// </summary>
public sealed class StreamProvisioningTests
{
    private const int Timeout = 60_000;

    private static readonly TimeSpan ProvisionedDuplicateWindow = TimeSpan.FromMinutes(5);

    private readonly NatsContainerFixture _nats;

    /// <summary>
    /// Initializes a new instance of the <see cref="StreamProvisioningTests"/> class.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    public StreamProvisioningTests(NatsContainerFixture nats)
    {
        _nats = nats;
    }

    /// <summary>
    /// With <c>ProvisionStreams</c> off, a silo whose event stream doesn't exist doesn't start, and the failure names
    /// the stream and the provider (see <see cref="Configuration.NatsStreamOptions.ProvisionStreams"/>).
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloDoesNotStartWhenStreamIsMissingAndProvisioningIsOff()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        await CreateStreamAsync(names.DeadLetterStream, names.DeadLetterSubjectPrefix, cancellationToken);

        await AssertSiloDoesNotStartAsync(names, names.Stream, $"{names.SubjectPrefix}.>", cancellationToken);
    }

    /// <summary>
    /// With <c>ProvisionStreams</c> off, a silo whose dead-letter stream doesn't exist doesn't start, and the failure
    /// names the dead-letter stream and the provider.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloDoesNotStartWhenDeadLetterStreamIsMissingAndProvisioningIsOff()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        await CreateStreamAsync(names.Stream, names.SubjectPrefix, cancellationToken);

        await AssertSiloDoesNotStartAsync(
            names,
            names.DeadLetterStream,
            $"{names.DeadLetterSubjectPrefix}.>",
            cancellationToken);
    }

    /// <summary>
    /// With <c>ProvisionStreams</c> off, a silo whose event stream exists but doesn't capture the provider's subjects
    /// doesn't start, and the failure names the stream and the subject.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloDoesNotStartWhenStreamDoesNotCaptureItsSubjectsAndProvisioningIsOff()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        await CreateStreamAsync(names.Stream, $"{names.SubjectPrefix}.0", cancellationToken);
        await CreateStreamAsync(names.DeadLetterStream, names.DeadLetterSubjectPrefix, cancellationToken);

        await AssertSiloDoesNotStartAsync(names, names.Stream, $"{names.SubjectPrefix}.>", cancellationToken);
    }

    /// <summary>
    /// With <c>ProvisionStreams</c> on, a silo creates both streams: on file storage, with limits retention, the
    /// configured duplicate window, and the provider's subjects.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloCreatesBothStreamsWhenProvisioningIsOn()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();

        await using (await NatsTestCluster.DeployAsync(_nats, names, cancellationToken, configure: Provision))
        {
        }

        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        AssertProvisioned(await GetConfigAsync(jetStream, names.Stream, cancellationToken), $"{names.SubjectPrefix}.>");
        AssertProvisioned(
            await GetConfigAsync(jetStream, names.DeadLetterStream, cancellationToken),
            $"{names.DeadLetterSubjectPrefix}.>");
    }

    /// <summary>
    /// With <c>ProvisionStreams</c> on, a silo keeps the settings and the other subjects of an existing stream, adds
    /// its subject, and sets the duplicate window.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloKeepsTheSettingsOfAnExistingStreamWhenProvisioningIsOn()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        var otherSubject = $"x{names.SubjectPrefix}.>";
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        await jetStream.CreateStreamAsync(
            new StreamConfig(names.Stream, [otherSubject])
            {
                Storage = StreamConfigStorage.File,
                MaxAge = TimeSpan.FromHours(1),
                DuplicateWindow = TimeSpan.FromMinutes(1),
            },
            cancellationToken);

        await using (await NatsTestCluster.DeployAsync(_nats, names, cancellationToken, configure: Provision))
        {
        }

        var config = await GetConfigAsync(jetStream, names.Stream, cancellationToken);
        Assert.Equal([otherSubject, $"{names.SubjectPrefix}.>"], config.Subjects);
        Assert.Equal(TimeSpan.FromHours(1), config.MaxAge);
        Assert.Equal(ProvisionedDuplicateWindow, config.DuplicateWindow);
    }

    /// <summary>
    /// A silo that restarts with <c>ProvisionStreams</c> on reuses the streams and the durable consumers it
    /// provisioned before, and delivers events again.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task RestartedSiloReusesProvisionedStreamsAndConsumers()
    {
        const int partitionCount = 4;
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        Action<NatsStreamOptions> configure = options =>
        {
            Provision(options);
            options.PartitionCount = partitionCount;
        };
        await using (await NatsTestCluster.DeployAsync(_nats, names, cancellationToken, configure: configure))
        {
        }

        await using var restarted = await NatsTestCluster.DeployAsync(_nats, names, cancellationToken, configure: configure);
        var published = TestEvent.Placed("evt-0001", "order-1");
        var consumer = await restarted.SubscribeAsync(published.StreamNamespace, published.StreamKey);
        await restarted.Producer.PublishAsync([published]);

        var received = Assert.Single(await restarted.WaitForAsync(consumer, 1, cancellationToken));
        Assert.Equal(published.Id, received.CloudEvent.Id);
        await using var connection = _nats.Connect();
        var consumers = new List<string>();
        await foreach (var name in new NatsJSContext(connection).ListConsumerNamesAsync(names.Stream, cancellationToken))
        {
            consumers.Add(name);
        }

        Assert.Equal(
            Enumerable.Range(0, partitionCount).Select(partition => $"{names.Provider}-{partition}").Order(StringComparer.Ordinal),
            consumers.Order(StringComparer.Ordinal));
    }

    /// <summary>
    /// With <c>ProvisionStreams</c> on, two providers of one silo that share the streams but publish under different
    /// subject prefixes both start, even though the silo provisions the streams for both at the same time, and the
    /// streams end up capturing the subjects of both.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloWithTwoProvidersOnSharedStreamsProvisionsTheSubjectsOfBoth()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        var otherSubjectPrefix = $"b{names.SubjectPrefix}";
        var otherDeadLetterSubjectPrefix = $"dlq.b{names.SubjectPrefix}";
        var builder = NatsTestCluster.CreateBuilder(_nats, names, new ReceivedEvents(), configure: Provision);
        builder.ConfigureSilo((_, silo) => silo.AddNatsStreams($"{names.Provider}-b", options =>
        {
            options.StreamName = names.Stream;
            options.SubjectPrefix = otherSubjectPrefix;
            options.DeadLetterStreamName = names.DeadLetterStream;
            options.DeadLetterSubjectPrefix = otherDeadLetterSubjectPrefix;
            Provision(options);
        }));
        builder.Options.InitializeClientOnDeploy = false;

        await using (var cluster = builder.Build())
        {
            await cluster.DeployAsync(cancellationToken);
        }

        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var stream = await GetConfigAsync(jetStream, names.Stream, cancellationToken);
        Assert.Equal(
            new[] { $"{names.SubjectPrefix}.>", $"{otherSubjectPrefix}.>" }.Order(StringComparer.Ordinal),
            stream.Subjects!.Order(StringComparer.Ordinal));
        var deadLetterStream = await GetConfigAsync(jetStream, names.DeadLetterStream, cancellationToken);
        Assert.Equal(
            new[] { $"{names.DeadLetterSubjectPrefix}.>", $"{otherDeadLetterSubjectPrefix}.>" }.Order(StringComparer.Ordinal),
            deadLetterStream.Subjects!.Order(StringComparer.Ordinal));
    }

    /// <summary>
    /// With <c>ProvisionStreams</c> on, an existing stream on memory storage, which NATS can't move to file storage,
    /// is used as it is when it captures the provider's subject: the silo starts, and the stream isn't changed.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloUsesAnExistingMemoryStreamThatCapturesItsSubjectWhenProvisioningIsOn()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        await jetStream.CreateStreamAsync(
            new StreamConfig(names.Stream, [$"{names.SubjectPrefix}.>"]) { Storage = StreamConfigStorage.Memory },
            cancellationToken);

        await using (await NatsTestCluster.DeployAsync(_nats, names, cancellationToken, configure: Provision))
        {
        }

        var config = await GetConfigAsync(jetStream, names.Stream, cancellationToken);
        Assert.Equal(StreamConfigStorage.Memory, config.Storage);
        Assert.NotEqual(ProvisionedDuplicateWindow, config.DuplicateWindow);
    }

    /// <summary>
    /// A silo whose NATS server can't be reached doesn't start: the stream check fails instead of waiting forever,
    /// and the failure names the provider and the stream.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloDoesNotStartWhenNatsIsUnreachable()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        var builder = NatsTestCluster.CreateBuilder(_nats, names, new ReceivedEvents());
        builder.ConfigureSilo((_, silo) => silo.Services.AddSingleton<INatsConnection>(
            _ => new NatsConnection(new NatsOpts { Url = "nats://127.0.0.1:1" })));
        builder.Options.InitializeClientOnDeploy = false;
        await using var cluster = builder.Build();

        var exception = await Assert.ThrowsAnyAsync<Exception>(() => cluster.DeployAsync(cancellationToken));

        var failure = Exceptions.Find<OrleansConfigurationException>(exception);
        Assert.NotNull(failure);
        Assert.Contains(
            $"NATS stream provider '{names.Provider}': stream '{names.Stream}' can't be checked",
            failure.Message,
            StringComparison.Ordinal);
    }

    private static void Provision(NatsStreamOptions options)
    {
        options.ProvisionStreams = true;
        options.DuplicateWindow = ProvisionedDuplicateWindow;
    }

    private static void AssertProvisioned(StreamConfig config, string subject)
    {
        Assert.Equal([subject], config.Subjects);
        Assert.Equal(StreamConfigStorage.File, config.Storage);
        Assert.Equal(StreamConfigRetention.Limits, config.Retention);
        Assert.Equal(ProvisionedDuplicateWindow, config.DuplicateWindow);
    }

    private static async Task<StreamConfig> GetConfigAsync(
        INatsJSContext jetStream,
        string streamName,
        CancellationToken cancellationToken)
    {
        var stream = await jetStream.GetStreamAsync(streamName, cancellationToken: cancellationToken);
        return stream.Info.Config;
    }

    /// <summary>
    /// Asserts that a cluster with provisioning off doesn't start, and that the failure names the provider, the
    /// stream, and the subject.
    /// </summary>
    /// <remarks>
    /// The provisioner throws an <see cref="OrleansConfigurationException"/>. Orleans may wrap it, so it's looked for
    /// anywhere in the chain.
    /// </remarks>
    private async Task AssertSiloDoesNotStartAsync(
        NatsTestNames names,
        string streamName,
        string subject,
        CancellationToken cancellationToken)
    {
        var builder = NatsTestCluster.CreateBuilder(
            _nats,
            names,
            new ReceivedEvents(),
            configure: options => options.ProvisionStreams = false);
        builder.Options.InitializeClientOnDeploy = false;
        await using var cluster = builder.Build();

        var exception = await Assert.ThrowsAnyAsync<Exception>(() => cluster.DeployAsync(cancellationToken));

        var failure = Exceptions.Find<OrleansConfigurationException>(exception);
        Assert.NotNull(failure);
        Assert.Contains($"NATS stream provider '{names.Provider}': stream '{streamName}'", failure.Message, StringComparison.Ordinal);
        Assert.Contains($"'{subject}'", failure.Message, StringComparison.Ordinal);
    }

    private async Task CreateStreamAsync(string streamName, string subjectPrefix, CancellationToken cancellationToken)
    {
        await using var connection = _nats.Connect();
        await NatsTestStream.CreateAsync(new NatsJSContext(connection), streamName, subjectPrefix, cancellationToken);
    }
}
