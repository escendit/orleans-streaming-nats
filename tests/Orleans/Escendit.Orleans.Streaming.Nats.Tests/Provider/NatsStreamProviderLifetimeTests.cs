// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans;
using global::Orleans.Runtime;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamProviderLifetime"/>, with a fake lifecycle.
/// </summary>
public sealed class NatsStreamProviderLifetimeTests
{
    private const string ProviderName = "nats";

    /// <summary>
    /// The lifetime joins the lifecycle at a stage that stops after grain deactivation and after the stream
    /// provider's pulling agents, so a grain can still publish while it deactivates.
    /// </summary>
    [Fact]
    public void ParticipateSubscribesAtRuntimeGrainServicesStage()
    {
        using var lifetime = new NatsStreamProviderLifetime(ProviderName);
        var lifecycle = new FakeLifecycle();

        lifetime.Participate((ISiloLifecycle)lifecycle);

        var subscription = Assert.Single(lifecycle.Subscriptions);
        Assert.Equal(ServiceLifecycleStage.RuntimeGrainServices, subscription.Stage);
        Assert.True(subscription.Stage < ServiceLifecycleStage.GrainDeactivation);
        Assert.True(subscription.Stage < ServiceLifecycleStage.ApplicationServices);
        Assert.Contains(ProviderName, subscription.ObserverName, StringComparison.Ordinal);
    }

    /// <summary>
    /// Starting the lifecycle leaves the token alone.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task TokenIsNotCancelledWhenTheLifecycleStarts()
    {
        using var lifetime = new NatsStreamProviderLifetime(ProviderName);
        var lifecycle = new FakeLifecycle();
        lifetime.Participate((ISiloLifecycle)lifecycle);

        await lifecycle.StartAsync(TestContext.Current.CancellationToken);

        Assert.False(lifetime.Token.IsCancellationRequested);
    }

    /// <summary>
    /// Stopping the silo lifecycle cancels the token.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task TokenIsCancelledWhenTheSiloLifecycleStops()
    {
        using var lifetime = new NatsStreamProviderLifetime(ProviderName);
        var lifecycle = new FakeLifecycle();
        lifetime.Participate((ISiloLifecycle)lifecycle);
        await lifecycle.StartAsync(TestContext.Current.CancellationToken);

        await lifecycle.StopAsync(TestContext.Current.CancellationToken);

        Assert.True(lifetime.Token.IsCancellationRequested);
    }

    /// <summary>
    /// Stopping the client lifecycle cancels the token.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task TokenIsCancelledWhenTheClientLifecycleStops()
    {
        using var lifetime = new NatsStreamProviderLifetime(ProviderName);
        var lifecycle = new FakeLifecycle();
        lifetime.Participate((IClusterClientLifecycle)lifecycle);
        await lifecycle.StartAsync(TestContext.Current.CancellationToken);

        await lifecycle.StopAsync(TestContext.Current.CancellationToken);

        Assert.True(lifetime.Token.IsCancellationRequested);
    }

    /// <summary>
    /// The token can still be read after the lifetime is disposed, so an adapter created earlier keeps working.
    /// </summary>
    [Fact]
    public void TokenCanBeReadAfterDispose()
    {
        var lifetime = new NatsStreamProviderLifetime(ProviderName);
        var token = lifetime.Token;

        lifetime.Dispose();

        Assert.Equal(token, lifetime.Token);
    }

    /// <summary>
    /// A lifetime needs the provider name; a name of white space only counts as empty.
    /// </summary>
    /// <param name="name">The invalid name.</param>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("\t")]
    public void ConstructorRejectsMissingName(string? name) =>
        Assert.ThrowsAny<ArgumentException>(() => new NatsStreamProviderLifetime(name!));
}
