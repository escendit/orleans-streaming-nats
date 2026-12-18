// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Builder;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Tests.Hosting;
using global::Orleans.Configuration;
using global::Orleans.Hosting;
using global::Orleans.Streams;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamConfiguratorExtensions"/>, and for the Orleans configurator extensions the NATS
/// configurators inherit.
/// </summary>
public sealed class NatsStreamConfiguratorExtensionsTests
{
    private const string ProviderName = "nats";
    private const string OtherProviderName = "other";

    /// <summary>
    /// <c>ConfigurePartitioning</c> sets the partition count of the provider.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigurePartitioningSetsPartitionCount()
    {
        var builder = WithConnection(new FakeSiloBuilder());

        builder.AddNatsStreams(ProviderName, (ISiloNatsStreamConfigurator c) => c.ConfigurePartitioning(16));

        await using var services = builder.Services.BuildServiceProvider();
        Assert.Equal(16, GetOptions<NatsStreamOptions>(services, ProviderName).PartitionCount);
    }

    /// <summary>
    /// <c>ConfigurePartitioning</c> works on the client too, where publishing must pick the same partitions as the silo.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigurePartitioningSetsPartitionCountOnTheClient()
    {
        var builder = WithConnection(new FakeClientBuilder());

        builder.AddNatsStreams(ProviderName, (IClusterClientNatsStreamConfigurator c) => c.ConfigurePartitioning(16));

        await using var services = builder.Services.BuildServiceProvider();
        Assert.Equal(16, GetOptions<NatsStreamOptions>(services, ProviderName).PartitionCount);
    }

    /// <summary>
    /// <c>ConfigureCache</c> sets the size of the provider's queue cache.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigureCacheSetsCacheSize()
    {
        var builder = WithConnection(new FakeSiloBuilder());

        builder.AddNatsStreams(ProviderName, (ISiloNatsStreamConfigurator c) => c.ConfigureCache(512));

        await using var services = builder.Services.BuildServiceProvider();
        Assert.Equal(512, GetOptions<SimpleQueueCacheOptions>(services, ProviderName).CacheSize);
    }

    /// <summary>
    /// <c>ConfigureCache</c> without a size uses the Orleans default.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigureCacheDefaultsToTheOrleansCacheSize()
    {
        var builder = WithConnection(new FakeSiloBuilder());

        builder.AddNatsStreams(ProviderName, (ISiloNatsStreamConfigurator c) => c.ConfigureCache());

        await using var services = builder.Services.BuildServiceProvider();
        Assert.Equal(SimpleQueueCacheOptions.DEFAULT_CACHE_SIZE, GetOptions<SimpleQueueCacheOptions>(services, ProviderName).CacheSize);
    }

    /// <summary>
    /// <c>ConfigureNats</c> configures the named options of its provider only.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigureNatsConfiguresNamedOptionsOnly()
    {
        var builder = WithConnection(new FakeSiloBuilder());

        builder.AddNatsStreams(
            ProviderName,
            (ISiloNatsStreamConfigurator c) => c.ConfigureNats(ob => ob.Configure(options => options.StreamName = "ORDERS")));
        builder.AddNatsStreams(
            OtherProviderName,
            (ISiloNatsStreamConfigurator c) => c.ConfigureNats(ob => ob.Configure(options => options.StreamName = "INVOICES")));

        await using var services = builder.Services.BuildServiceProvider();
        Assert.Equal("ORDERS", GetOptions<NatsStreamOptions>(services, ProviderName).StreamName);
        Assert.Equal("INVOICES", GetOptions<NatsStreamOptions>(services, OtherProviderName).StreamName);
    }

    /// <summary>
    /// The Orleans <c>ConfigureStreamPubSub</c> extension works on the NATS configurators.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ConfigureStreamPubSubWorksOnNatsConfigurator()
    {
        var builder = WithConnection(new FakeSiloBuilder());

        builder.AddNatsStreams(
            ProviderName,
            (ISiloNatsStreamConfigurator c) => c.ConfigureStreamPubSub(StreamPubSubType.ImplicitOnly));

        await using var services = builder.Services.BuildServiceProvider();
        Assert.Equal(StreamPubSubType.ImplicitOnly, GetOptions<StreamPubSubOptions>(services, ProviderName).PubSubType);
    }

    /// <summary>
    /// The extensions reject null arguments.
    /// </summary>
    [Fact]
    public void ExtensionsRejectNullArguments()
    {
        ISiloNatsStreamConfigurator? configurator = null;
        new FakeSiloBuilder().AddNatsStreams(ProviderName, (ISiloNatsStreamConfigurator c) => configurator = c);

        Assert.Throws<ArgumentNullException>(() => NatsStreamConfiguratorExtensions.ConfigureNats(null!, _ => { }));
        Assert.Throws<ArgumentNullException>(() => configurator!.ConfigureNats(null!));
        Assert.Throws<ArgumentNullException>(() => NatsStreamConfiguratorExtensions.ConfigurePartitioning(null!, 4));
        Assert.Throws<ArgumentNullException>(() => NatsStreamConfiguratorExtensions.ConfigureCache(null!, 4));
    }

    private static FakeSiloBuilder WithConnection(FakeSiloBuilder builder)
    {
        builder.Services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        return builder;
    }

    private static FakeClientBuilder WithConnection(FakeClientBuilder builder)
    {
        builder.Services.AddSingleton<INatsConnection>(_ => new NatsConnection());
        return builder;
    }

    private static T GetOptions<T>(IServiceProvider services, string name)
        where T : class =>
        services.GetRequiredService<IOptionsMonitor<T>>().Get(name);
}
