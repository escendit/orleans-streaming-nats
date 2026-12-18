// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Text;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Escendit.Orleans.Streaming.Nats.Provider;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsDeadLetterPublisher"/>, with a fake JetStream publisher.
/// </summary>
public class NatsDeadLetterPublisherTests
{
    private const string Subject = "events.6.org-01.sales.order.placed.v1.order-12345";
    private const string Data = "{\"orderId\":\"order-12345\"}";

    private readonly FakeNatsJetStreamPublisher _publisher = new()
    {
        Ack = index => new("EVENTS_DLQ", (ulong)index + 1, Duplicate: false),
    };

    /// <summary>
    /// A message is published to its dead-letter subject with its body, its headers, and the reason headers, and is
    /// stored when the dead-letter stream acknowledges it.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task MessageIsPublishedToDeadLetterSubjectWithBodyAndReasonHeaders()
    {
        var deadLetters = CreatePublisher();

        var result = await deadLetters.PublishAsync(
            Message(numDelivered: 6),
            NatsDeadLetter.DeliveryFailedReason,
            "nats-6",
            TestContext.Current.CancellationToken);

        Assert.True(result.IsStored);
        Assert.Null(result.Failure);
        var published = Assert.Single(_publisher.Published);
        Assert.Equal("dlq.events." + Subject, published.Subject);
        Assert.Equal(Data, Encoding.UTF8.GetString(published.Data));
        Assert.Equal("evt-41", published.Headers["ce-id"].ToString());
        Assert.Equal("delivery-failed", published.Headers[NatsDeadLetter.ReasonHeader].ToString());
        Assert.Equal("nats-6", published.Headers[NatsDeadLetter.ConsumerHeader].ToString());
        Assert.Equal("6", published.Headers[NatsDeadLetter.DeliveredHeader].ToString());
        Assert.Equal("41", published.Headers[NatsDeadLetter.StreamSequenceHeader].ToString());
    }

    /// <summary>
    /// The publish gets the caller's cancellation token.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task PublishGetsCancellationToken()
    {
        using var source = new CancellationTokenSource();
        var deadLetters = CreatePublisher();

        await deadLetters.PublishAsync(Message(), NatsDeadLetter.DecodeFailedReason, "nats-6", source.Token);

        Assert.Equal(source.Token, Assert.Single(_publisher.Published).CancellationToken);
    }

    /// <summary>
    /// A duplicate acknowledgement means the dead-letter stream already holds the message, so it counts as stored.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DuplicateAckCountsAsStored()
    {
        _publisher.Ack = _ => new("EVENTS_DLQ", 7, Duplicate: true);
        var deadLetters = CreatePublisher();

        var result = await deadLetters.PublishAsync(
            Message(),
            NatsDeadLetter.DeliveryFailedReason,
            "nats-6",
            TestContext.Current.CancellationToken);

        Assert.True(result.IsStored);
    }

    /// <summary>
    /// An acknowledgement with an error, or from another stream than the dead-letter stream, means the message isn't
    /// stored where it should be. The failure names neither the subject nor the data.
    /// </summary>
    /// <param name="stream">The stream of the acknowledgement.</param>
    /// <param name="errorCode">The error code of the acknowledgement.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData("EVENTS_DLQ", 10077)]
    [InlineData("EVENTS", null)]
    [InlineData(null, null)]
    public async Task RejectedAckIsNotStored(string? stream, int? errorCode)
    {
        _publisher.Ack = _ => new(stream, 0, Duplicate: false, errorCode, errorCode is null ? null : "maximum messages exceeded");
        var deadLetters = CreatePublisher();

        var result = await deadLetters.PublishAsync(
            Message(),
            NatsDeadLetter.DeliveryFailedReason,
            "nats-6",
            TestContext.Current.CancellationToken);

        Assert.False(result.IsStored);
        var failure = Assert.IsType<NatsPublishException>(result.Failure);
        Assert.DoesNotContain(Subject, failure.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("order-12345", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A failure of the NATS client, such as no responders when the dead-letter stream is missing, isn't thrown: it's
    /// returned, so the caller can leave the message in the event stream.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ClientFailureIsReturnedNotThrown()
    {
        var exception = new NatsException("no responders");
        _publisher.Exception = exception;
        var deadLetters = CreatePublisher();

        var result = await deadLetters.PublishAsync(
            Message(),
            NatsDeadLetter.DeliveryFailedReason,
            "nats-6",
            TestContext.Current.CancellationToken);

        Assert.False(result.IsStored);
        Assert.Same(exception, result.Failure);
    }

    /// <summary>
    /// A cancelled publish is thrown, not returned as a failure.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CancellationIsThrown()
    {
        _publisher.Exception = new OperationCanceledException();
        var deadLetters = CreatePublisher();

        await Assert.ThrowsAsync<OperationCanceledException>(async () => await deadLetters.PublishAsync(
            Message(),
            NatsDeadLetter.DeliveryFailedReason,
            "nats-6",
            TestContext.Current.CancellationToken));
    }

    private static NatsReceivedMessage Message(ulong numDelivered = 1) =>
        new(
            Subject,
            new NatsHeaders { ["ce-id"] = "evt-41" },
            Encoding.UTF8.GetBytes(Data),
            41,
            numDelivered,
            new FakeNatsMessageAcknowledger());

    private NatsDeadLetterPublisher CreatePublisher() => new(_publisher, "EVENTS_DLQ", "dlq.events");
}
