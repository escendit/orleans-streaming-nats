// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.Hosting;

using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using global::Orleans.Runtime;
using global::Orleans.TestingHost;
using NATS.Client.JetStream;
using Xunit;

/// <summary>
/// Tests of how a silo treats the JetStream streams at startup.
/// </summary>
public sealed class StreamProvisioningTests
{
    private const int Timeout = 60_000;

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
