// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Hosting;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans;
using global::Orleans.Hosting;
using global::Orleans.Streams;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsClientBuilderExtensions"/>, on a fake client builder.
/// </summary>
public sealed class NatsClientBuilderExtensionsTests
{
    private const string ProviderName = "nats";
    private const string OtherProviderName = "other";

    /// <summary>
    /// The extension registers a named stream provider whose queue adapter factory is the NATS one.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task AddNatsStreamsRegistersNamedAdapterFactory()
    {
        var builder = CreateBuilder();

        builder.AddNatsStreams(ProviderName);

        await using var services = builder.Services.BuildServiceProvider();
        var factory = services.GetRequiredKeyedService<IQueueAdapterFactory>(ProviderName);
        Assert.IsType<NatsQueueAdapterFactory>(factory);
        Assert.Contains(
            builder.Services,
            descriptor => descriptor.ServiceType == typeof(IStreamProvider) && Equals(descriptor.ServiceKey, ProviderName));
    }

    /// <summary>
    /// The options overload configures the named options of the provider.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task AddNatsStreamsAppliesConfiguredOptionsToTheNamedOptions()
    {
        var builder = CreateBuilder();

        builder.AddNatsStreams(ProviderName, options => options.StreamName = "ORDERS");

        await using var services = builder.Services.BuildServiceProvider();
        Assert.Equal("ORDERS", services.GetRequiredService<IOptionsMonitor<NatsStreamOptions>>().Get(ProviderName).StreamName);
    }

    /// <summary>
    /// Valid options and a registered connection pass the startup validation.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StartupValidationPassesForValidOptions()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        services.GetRequiredService<IStartupValidator>().Validate();
    }

    /// <summary>
    /// Invalid options fail the startup validation, with the validator's message.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StartupValidationFailsWithTheValidatorMessage()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName, options => options.PartitionCount = 0);

        await using var services = builder.Services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(
            () => services.GetRequiredService<IStartupValidator>().Validate());
        Assert.Contains(
            $"NATS stream provider '{ProviderName}': PartitionCount '0' must be between 1 and 1024.",
            exception.Failures);
    }

    /// <summary>
    /// The startup validation fails when no NATS connection is registered for the provider.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StartupValidationFailsWhenNoNatsConnectionIsRegistered()
    {
        var builder = CreateBuilder(connection: false);
        builder.AddNatsStreams(ProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(
            () => services.GetRequiredService<IStartupValidator>().Validate());
        Assert.Contains(
            $"NATS stream provider '{ProviderName}': no INatsConnection is registered (keyed by '{ProviderName}' or unkeyed).",
            exception.Failures);
    }

    /// <summary>
    /// The provider's lifetime joins the client lifecycle, so the client's shutdown cancels its publishes.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task LifetimeParticipatesInTheClientLifecycle()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        var lifetime = services.GetRequiredKeyedService<NatsStreamProviderLifetime>(ProviderName);
        Assert.Contains(lifetime, GetParticipantsOfThisLibrary<IClusterClientLifecycle>(builder, services));
    }

    /// <summary>
    /// The durable consumers of a provider are prefixed with the provider name by default, so two providers on one
    /// stream don't share consumers.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConsumerPrefixDefaultsToTheProviderName()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);
        builder.AddNatsStreams(OtherProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        var monitor = services.GetRequiredService<IOptionsMonitor<NatsStreamOptions>>();
        Assert.Equal(ProviderName, monitor.Get(ProviderName).ConsumerPrefix);
        Assert.Equal(OtherProviderName, monitor.Get(OtherProviderName).ConsumerPrefix);
    }

    /// <summary>
    /// A configured consumer prefix replaces the default one, including an empty prefix.
    /// </summary>
    /// <param name="consumerPrefix">The configured prefix.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData("orders")]
    [InlineData("")]
    public async Task ConfiguredConsumerPrefixReplacesTheDefault(string consumerPrefix)
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName, options => options.ConsumerPrefix = consumerPrefix);

        await using var services = builder.Services.BuildServiceProvider();

        var monitor = services.GetRequiredService<IOptionsMonitor<NatsStreamOptions>>();
        Assert.Equal(consumerPrefix, monitor.Get(ProviderName).ConsumerPrefix);
    }

    /// <summary>
    /// A client creates no consumers, so it doesn't check that providers share them.
    /// </summary>
    [Fact]
    public void ConsumerConflictValidatorIsNotRegisteredOnTheClient()
    {
        var builder = CreateBuilder();

        builder.AddNatsStreams(ProviderName, options => options.ConsumerPrefix = "shared");
        builder.AddNatsStreams(OtherProviderName, options => options.ConsumerPrefix = "shared");

        Assert.DoesNotContain(
            builder.Services,
            descriptor => descriptor.ServiceType == typeof(IConfigurationValidator)
                && descriptor.ImplementationType?.Assembly == typeof(NatsQueueAdapterFactory).Assembly);
    }

    /// <summary>
    /// A client doesn't verify or provision streams: it publishes, and doesn't need the permission to manage them.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StreamProvisioningIsNotRegisteredOnTheClient()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName, options => options.ProvisionStreams = true);

        await using var services = builder.Services.BuildServiceProvider();

        Assert.DoesNotContain(
            GetParticipantsOfThisLibrary<IClusterClientLifecycle>(builder, services),
            participant => participant is NatsStreamProvisioningParticipant);
        Assert.DoesNotContain(builder.Services, descriptor => descriptor.ServiceType == typeof(ILifecycleParticipant<ISiloLifecycle>));
    }

    /// <summary>
    /// The configure delegate gets the provider's configurator.
    /// </summary>
    [Fact]
    public void AddNatsStreamsPassesTheConfiguratorOfTheProvider()
    {
        var builder = CreateBuilder();
        IClusterClientNatsStreamConfigurator? configurator = null;

        builder.AddNatsStreams(ProviderName, c => configurator = c);

        Assert.NotNull(configurator);
        Assert.Equal(ProviderName, configurator.Name);
    }

    /// <summary>
    /// The extension returns the builder, for chaining.
    /// </summary>
    [Fact]
    public void AddNatsStreamsReturnsTheBuilder()
    {
        var builder = CreateBuilder();

        Assert.Same(builder, builder.AddNatsStreams(ProviderName));
    }

    /// <summary>
    /// A provider needs a builder and a name; a name of white space only counts as empty.
    /// </summary>
    /// <param name="name">The invalid name.</param>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("\t")]
    public void AddNatsStreamsRejectsMissingName(string? name)
    {
        var builder = CreateBuilder();

        Assert.ThrowsAny<ArgumentException>(() => builder.AddNatsStreams(name!));
        Assert.ThrowsAny<ArgumentException>(() => builder.AddNatsStreams(name!, (Action<NatsStreamOptions>)(_ => { })));
    }

    /// <summary>
    /// A null builder or a null options delegate is rejected.
    /// </summary>
    [Fact]
    public void AddNatsStreamsRejectsNullArguments()
    {
        Assert.Throws<ArgumentNullException>(() => NatsClientBuilderExtensions.AddNatsStreams(null!, ProviderName));
        Assert.Throws<ArgumentNullException>(
            () => CreateBuilder().AddNatsStreams(ProviderName, (Action<NatsStreamOptions>)null!));
    }

    /// <summary>
    /// Creates the lifecycle participants registered by this library. The ones Orleans registers need the Orleans
    /// runtime, which the fake builder doesn't have.
    /// </summary>
    private static List<object> GetParticipantsOfThisLibrary<TLifecycle>(FakeClientBuilder builder, IServiceProvider services)
        where TLifecycle : ILifecycleObservable =>
        builder.Services
            .Where(descriptor => descriptor.ServiceType == typeof(ILifecycleParticipant<TLifecycle>))
            .Select(descriptor => descriptor.ImplementationFactory)
            .OfType<Func<IServiceProvider, object>>()
            .Where(factory => factory.Method.DeclaringType?.Assembly == typeof(NatsQueueAdapterFactory).Assembly)
            .Select(factory => factory(services))
            .ToList();

    private static FakeClientBuilder CreateBuilder(bool connection = true)
    {
        var builder = new FakeClientBuilder();
        builder.Services.AddLogging();
        if (connection)
        {
            builder.Services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        }

        return builder;
    }
}
