// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans;
using global::Orleans.Runtime;
using NATS.Client.JetStream.Models;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamProvisioningParticipant"/>, with a fake lifecycle and an in-memory JetStream.
/// </summary>
public sealed class NatsStreamProvisioningParticipantTests
{
    private const string ProviderName = "nats";

    private readonly FakeNatsJetStreamStreamClient _client = new();
    private readonly FakeLifecycle _lifecycle = new();
    private int _provisionersCreated;

    /// <summary>
    /// The participant joins the silo lifecycle after the runtime services, and before the stream provider
    /// initializes (<see cref="ServiceLifecycleStage.ApplicationServices"/>) and its receivers create the consumers
    /// (<see cref="ServiceLifecycleStage.Active"/>).
    /// </summary>
    [Fact]
    public void ParticipateSubscribesBeforeTheStreamProviderInitializes()
    {
        CreateParticipant().Participate(_lifecycle);

        var subscription = Assert.Single(_lifecycle.Subscriptions);
        Assert.Equal(ServiceLifecycleStage.AfterRuntimeGrainServices, subscription.Stage);
        Assert.True(subscription.Stage < ServiceLifecycleStage.ApplicationServices);
        Assert.Contains(ProviderName, subscription.ObserverName, StringComparison.Ordinal);
    }

    /// <summary>
    /// The provisioner is created when the lifecycle starts, not before, so the options and the connection are
    /// resolved only after the options were validated.
    /// </summary>
    [Fact]
    public void ParticipateDoesNotCreateTheProvisioner()
    {
        CreateParticipant().Participate(_lifecycle);

        Assert.Equal(0, _provisionersCreated);
    }

    /// <summary>
    /// Starting the lifecycle verifies the streams, with the token of the start.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StartVerifiesTheStreams()
    {
        _client.Add(new StreamConfig("EVENTS", ["events.>"]));
        _client.Add(new StreamConfig("EVENTS_DLQ", ["dlq.events.>"]));
        CreateParticipant().Participate(_lifecycle);
        using var cancellation = new CancellationTokenSource();

        await _lifecycle.StartAsync(cancellation.Token);

        Assert.Equal(1, _provisionersCreated);
        Assert.Equal(2, _client.Tokens.Count);
        Assert.All(_client.Tokens, token => Assert.Equal(cancellation.Token, token));
    }

    /// <summary>
    /// A failed verification fails the start of the lifecycle, so the silo doesn't start.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StartFailsWhenVerificationFails()
    {
        CreateParticipant().Participate(_lifecycle);

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => _lifecycle.StartAsync(TestContext.Current.CancellationToken));

        Assert.Contains("stream 'EVENTS' doesn't exist", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Stopping the lifecycle doesn't touch the streams.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task StopDoesNotTouchTheStreams()
    {
        CreateParticipant().Participate(_lifecycle);

        await _lifecycle.StopAsync(TestContext.Current.CancellationToken);

        Assert.Empty(_client.Tokens);
    }

    private NatsStreamProvisioningParticipant CreateParticipant() =>
        new(ProviderName, () =>
        {
            _provisionersCreated++;
            return new NatsStreamProvisioner(
                ProviderName,
                new NatsStreamOptions(),
                _client,
                new FakeLogger<NatsStreamProvisioner>());
        });
}
