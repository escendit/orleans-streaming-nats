// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.Hosting;

using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using global::Orleans.TestingHost;
using Xunit;
using Xunit.Sdk;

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
    /// With <c>ProvisionStreams</c> off, a silo whose stream doesn't exist should not start, and the failure should
    /// name the stream and the provider (see <see cref="Configuration.NatsStreamOptions.ProvisionStreams"/>). The
    /// provider doesn't verify its streams at startup yet, so today that expectation fails: the silo starts.
    /// </summary>
    /// <remarks>
    /// TODO(#23): when the provider verifies its streams at startup, this test fails because the expectation holds.
    /// Then remove the <see cref="ThrowsAnyException"/> wrapper, call <see cref="AssertSiloDoesNotStartAsync"/>
    /// directly, and rename the test to <c>SiloDoesNotStartWhenStreamIsMissingAndProvisioningIsOff</c>.
    /// </remarks>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SiloStillStartsWhenStreamIsMissingAndProvisioningIsOff()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var names = NatsTestNames.ForCurrentTest();
        var builder = NatsTestCluster.CreateBuilder(
            _nats,
            names,
            new ReceivedEvents(),
            configure: options => options.ProvisionStreams = false);
        builder.Options.InitializeClientOnDeploy = false;
        await using var cluster = builder.Build();

        var failure = await Assert.ThrowsAsync<ThrowsAnyException>(
            () => AssertSiloDoesNotStartAsync(cluster, names, cancellationToken));

        Assert.Contains("No exception was thrown", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Asserts that a cluster doesn't start, and that the failure names the test's stream and provider.
    /// </summary>
    private static async Task AssertSiloDoesNotStartAsync(
        InProcessTestCluster cluster,
        NatsTestNames names,
        CancellationToken cancellationToken)
    {
        var exception = await Assert.ThrowsAnyAsync<Exception>(() => cluster.DeployAsync(cancellationToken));

        var messages = string.Join(Environment.NewLine, Messages(exception));
        Assert.Contains(names.Stream, messages, StringComparison.Ordinal);
        Assert.Contains(names.Provider, messages, StringComparison.Ordinal);
    }

    private static IEnumerable<string> Messages(Exception? exception) =>
        exception switch
        {
            null => [],
            AggregateException aggregate => [aggregate.Message, .. aggregate.InnerExceptions.SelectMany(Messages)],
            _ => [exception.Message, .. Messages(exception.InnerException)],
        };
}
