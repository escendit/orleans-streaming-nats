// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.Hosting;

using global::Orleans.Hosting;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using global::Orleans.TestingHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsSiloBuilderExtensions"/> on a silo of an Orleans test cluster.
/// </summary>
public sealed class NatsSiloBuilderExtensionsTests
{
    private const string ProviderName = "nats-invalid-options";

    /// <summary>
    /// A silo with invalid NATS stream options doesn't start, and the failure carries the validator's message. The
    /// validation runs before the silo connects to anything, so the test needs no NATS server.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task SiloDoesNotStartWithInvalidNatsStreamOptions()
    {
        var builder = new InProcessTestClusterBuilder(initialSilosCount: 1);
        builder.Options.InitializeClientOnDeploy = false;
        builder.ConfigureSilo((_, silo) =>
        {
            silo.Services.AddSingleton<INatsConnection>(_ => new NatsConnection());
            silo.AddNatsStreams(
                ProviderName,
                (ISiloNatsStreamConfigurator configurator) =>
                {
                    configurator.ConfigurePartitioning(0);
                    configurator.ConfigureStreamPubSub(StreamPubSubType.ImplicitOnly);
                });
        });
        await using var cluster = builder.Build();

        var exception = await Assert.ThrowsAnyAsync<Exception>(
            () => cluster.DeployAsync(TestContext.Current.CancellationToken));

        var validation = Assert.IsType<OptionsValidationException>(Find<OptionsValidationException>(exception));
        Assert.Equal(ProviderName, validation.OptionsName);
        Assert.Contains(
            $"NATS stream provider '{ProviderName}': PartitionCount '0' must be between 1 and 1024.",
            validation.Failures);
    }

    /// <summary>
    /// A silo with two providers that share the durable consumers of one stream doesn't start, and the failure names
    /// both providers. The check runs before the silo connects to anything, so the test needs no NATS server.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task SiloDoesNotStartWhenProvidersShareConsumers()
    {
        const string first = "nats-shared-first";
        const string second = "nats-shared-second";
        var builder = new InProcessTestClusterBuilder(initialSilosCount: 1);
        builder.Options.InitializeClientOnDeploy = false;
        builder.ConfigureSilo((_, silo) =>
        {
            silo.Services.AddSingleton<INatsConnection>(_ => new NatsConnection());
            silo.AddMemoryGrainStorage("PubSubStore");
            silo.AddNatsStreams(first, options => options.ConsumerPrefix = "shared");
            silo.AddNatsStreams(second, options => options.ConsumerPrefix = "shared");
        });
        await using var cluster = builder.Build();

        var exception = await Assert.ThrowsAnyAsync<Exception>(
            () => cluster.DeployAsync(TestContext.Current.CancellationToken));

        var configuration = Assert.IsType<OrleansConfigurationException>(Find<OrleansConfigurationException>(exception));
        Assert.Contains($"NATS stream providers '{first}', '{second}' share the durable consumers", configuration.Message, StringComparison.Ordinal);
    }

    private static T? Find<T>(Exception? exception)
        where T : Exception =>
        exception switch
        {
            null => null,
            T found => found,
            AggregateException aggregate => aggregate.InnerExceptions
                .Select(Find<T>)
                .FirstOrDefault(found => found is not null),
            _ => Find<T>(exception.InnerException),
        };
}
