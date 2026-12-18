// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Hosting;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using Escendit.Orleans.Streaming.Nats.Tests.Provider;
using global::Orleans;
using global::Orleans.Hosting;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsSiloBuilderExtensions"/>, on a fake silo builder.
/// </summary>
public sealed class NatsSiloBuilderExtensionsTests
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
        var monitor = services.GetRequiredService<IOptionsMonitor<NatsStreamOptions>>();
        Assert.Equal("ORDERS", monitor.Get(ProviderName).StreamName);
        Assert.Equal(NatsStreamOptions.DefaultStreamName, monitor.Get(OtherProviderName).StreamName);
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
    /// <param name="partitionCount">The invalid partition count.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(0)]
    [InlineData(1025)]
    public async Task StartupValidationFailsWithTheValidatorMessage(int partitionCount)
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName, options => options.PartitionCount = partitionCount);

        await using var services = builder.Services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(
            () => services.GetRequiredService<IStartupValidator>().Validate());
        Assert.Contains(
            $"NATS stream provider '{ProviderName}': PartitionCount '{partitionCount}' must be between 1 and 1024.",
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
        builder.Services.AddKeyedSingleton<INatsConnection>(OtherProviderName, (_, _) => new NatsConnection());
        builder.AddNatsStreams(ProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(
            () => services.GetRequiredService<IStartupValidator>().Validate());
        Assert.Contains(
            $"NATS stream provider '{ProviderName}': no INatsConnection is registered (keyed by '{ProviderName}' or unkeyed).",
            exception.Failures);
    }

    /// <summary>
    /// A connection keyed by the provider name is enough for the startup validation.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StartupValidationAcceptsAKeyedConnection()
    {
        var builder = CreateBuilder(connection: false);
        builder.Services.AddKeyedSingleton<INatsConnection>(ProviderName, (_, _) => new NatsConnection());
        builder.AddNatsStreams(ProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        services.GetRequiredService<IStartupValidator>().Validate();
    }

    /// <summary>
    /// Each provider is validated on its own: the message names the provider whose options are invalid.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StartupValidationNamesTheInvalidProvider()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);
        builder.AddNatsStreams(OtherProviderName, options => options.FetchBatchSize = 0);

        await using var services = builder.Services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(
            () => services.GetRequiredService<IStartupValidator>().Validate());
        Assert.Equal(OtherProviderName, exception.OptionsName);
        Assert.All(exception.Failures, failure => Assert.StartsWith($"NATS stream provider '{OtherProviderName}':", failure, StringComparison.Ordinal));
    }

    /// <summary>
    /// The options validator is registered once, however many providers there are.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task OptionsValidatorIsRegisteredOnce()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);
        builder.AddNatsStreams(OtherProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        Assert.Single(services.GetServices<IValidateOptions<NatsStreamOptions>>(), validator => validator is NatsStreamOptionsValidator);
    }

    /// <summary>
    /// The provider's lifetime joins the silo lifecycle, so the silo's shutdown cancels its publishes.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task LifetimeParticipatesInTheSiloLifecycle()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        var lifetime = services.GetRequiredKeyedService<NatsStreamProviderLifetime>(ProviderName);
        Assert.Contains(lifetime, GetParticipantsOfThisLibrary<ISiloLifecycle>(builder, services));
    }

    /// <summary>
    /// Each provider verifies or provisions its streams when the silo starts, with a participant of its own.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StreamProvisioningParticipatesInTheSiloLifecycle()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);
        builder.AddNatsStreams(OtherProviderName);
        await using var services = builder.Services.BuildServiceProvider();
        var lifecycle = new FakeLifecycle();

        foreach (var participant in GetParticipantsOfThisLibrary<ISiloLifecycle>(builder, services).OfType<NatsStreamProvisioningParticipant>())
        {
            participant.Participate(lifecycle);
        }

        Assert.Equal(
            [$"{nameof(NatsStreamProvisioningParticipant)}-{ProviderName}", $"{nameof(NatsStreamProvisioningParticipant)}-{OtherProviderName}"],
            lifecycle.Subscriptions.Select(subscription => subscription.ObserverName));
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
    /// A provider name that isn't a valid NATS name can't be the default consumer prefix: the startup validation says
    /// so, and a configured prefix fixes it.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StartupValidationFailsWhenTheProviderNameIsNotAValidConsumerPrefix()
    {
        const string dottedName = "orders.events";
        var builder = CreateBuilder();
        builder.AddNatsStreams(dottedName);

        await using var services = builder.Services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(
            () => services.GetRequiredService<IStartupValidator>().Validate());
        Assert.Contains(
            $"NATS stream provider '{dottedName}': ConsumerPrefix '{dottedName}' contains '.'.",
            exception.Failures);
    }

    /// <summary>
    /// Two providers on one stream with the same consumer prefix would bind the same durable consumers and split the
    /// messages between them, so the silo doesn't start. The message names both providers, the stream, and the prefix.
    /// </summary>
    /// <param name="consumerPrefix">The prefix both providers are configured with.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData("shared")]
    [InlineData("")]
    public async Task ConfigurationValidationFailsWhenProvidersShareConsumers(string consumerPrefix)
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName, options => options.ConsumerPrefix = consumerPrefix);
        builder.AddNatsStreams(OtherProviderName, options => options.ConsumerPrefix = consumerPrefix);

        await using var services = builder.Services.BuildServiceProvider();

        var exception = Assert.Throws<OrleansConfigurationException>(() => ValidateConfiguration(builder, services));
        Assert.Equal(
            $"NATS stream providers '{ProviderName}', '{OtherProviderName}' share the durable consumers of stream "
            + $"'{NatsStreamOptions.DefaultStreamName}' (ConsumerPrefix '{consumerPrefix}'). Configure a different "
            + "ConsumerPrefix for each provider.",
            exception.Message);
    }

    /// <summary>
    /// Providers on one stream with the default consumer prefixes, the provider names, don't share consumers.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigurationValidationPassesForProvidersWithDefaultConsumerPrefixes()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);
        builder.AddNatsStreams(OtherProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        ValidateConfiguration(builder, services);
    }

    /// <summary>
    /// The same consumer prefix on different streams names different consumers.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigurationValidationPassesForTheSamePrefixOnDifferentStreams()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName, options => options.ConsumerPrefix = "shared");
        builder.AddNatsStreams(
            OtherProviderName,
            options =>
            {
                options.ConsumerPrefix = "shared";
                options.StreamName = "ORDERS";
            });

        await using var services = builder.Services.BuildServiceProvider();

        ValidateConfiguration(builder, services);
    }

    /// <summary>
    /// Adding the same provider twice configures one provider, which doesn't conflict with itself.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigurationValidationPassesForAProviderAddedTwice()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName, options => options.ConsumerPrefix = "shared");
        builder.AddNatsStreams(ProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        ValidateConfiguration(builder, services);
    }

    /// <summary>
    /// The consumer check is registered once, however many providers there are.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConsumerConflictValidatorIsRegisteredOnce()
    {
        var builder = CreateBuilder();
        builder.AddNatsStreams(ProviderName);
        builder.AddNatsStreams(OtherProviderName);

        await using var services = builder.Services.BuildServiceProvider();

        Assert.Single(GetValidatorsOfThisLibrary(builder, services));
    }

    /// <summary>
    /// The configure delegate gets the provider's configurator.
    /// </summary>
    [Fact]
    public void AddNatsStreamsPassesTheConfiguratorOfTheProvider()
    {
        var builder = CreateBuilder();
        ISiloNatsStreamConfigurator? configurator = null;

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
        Assert.Same(builder, builder.AddNatsStreams(OtherProviderName, (Action<NatsStreamOptions>)(_ => { })));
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
        Assert.Throws<ArgumentNullException>(() => NatsSiloBuilderExtensions.AddNatsStreams(null!, ProviderName));
        Assert.Throws<ArgumentNullException>(
            () => NatsSiloBuilderExtensions.AddNatsStreams(null!, ProviderName, (Action<NatsStreamOptions>)(_ => { })));
        Assert.Throws<ArgumentNullException>(
            () => CreateBuilder().AddNatsStreams(ProviderName, (Action<NatsStreamOptions>)null!));
    }

    /// <summary>
    /// Runs the configuration validators registered by this library, as the silo does when it starts.
    /// </summary>
    private static void ValidateConfiguration(FakeSiloBuilder builder, IServiceProvider services)
    {
        foreach (var validator in GetValidatorsOfThisLibrary(builder, services))
        {
            validator.ValidateConfiguration();
        }
    }

    /// <summary>
    /// Creates the configuration validators registered by this library. The ones Orleans registers need the Orleans
    /// runtime, which the fake builder doesn't have.
    /// </summary>
    private static List<IConfigurationValidator> GetValidatorsOfThisLibrary(FakeSiloBuilder builder, IServiceProvider services) =>
        builder.Services
            .Where(descriptor => descriptor.ServiceType == typeof(IConfigurationValidator))
            .Where(descriptor => descriptor.ImplementationType?.Assembly == typeof(NatsQueueAdapterFactory).Assembly)
            .Select(descriptor => (IConfigurationValidator)ActivatorUtilities.CreateInstance(services, descriptor.ImplementationType!))
            .ToList();

    /// <summary>
    /// Creates the lifecycle participants registered by this library. The ones Orleans registers need the Orleans
    /// runtime, which the fake builder doesn't have.
    /// </summary>
    private static List<object> GetParticipantsOfThisLibrary<TLifecycle>(FakeSiloBuilder builder, IServiceProvider services)
        where TLifecycle : ILifecycleObservable =>
        builder.Services
            .Where(descriptor => descriptor.ServiceType == typeof(ILifecycleParticipant<TLifecycle>))
            .Select(descriptor => descriptor.ImplementationFactory)
            .OfType<Func<IServiceProvider, object>>()
            .Where(factory => factory.Method.DeclaringType?.Assembly == typeof(NatsQueueAdapterFactory).Assembly)
            .Select(factory => factory(services))
            .ToList();

    private static FakeSiloBuilder CreateBuilder(bool connection = true)
    {
        var builder = new FakeSiloBuilder();
        builder.Services.AddLogging();
        if (connection)
        {
            builder.Services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        }

        return builder;
    }
}
