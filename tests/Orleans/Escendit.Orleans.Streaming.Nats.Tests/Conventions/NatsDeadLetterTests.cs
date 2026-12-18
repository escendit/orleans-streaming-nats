// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using System.Globalization;
using Escendit.Orleans.Streaming.Nats.Conventions;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsDeadLetter"/>: the subject and the headers of a dead-lettered message, which are a wire
/// contract.
/// </summary>
public class NatsDeadLetterTests
{
    private const string Subject = "events.6.org-01.sales.order.placed.v1.order-12345";

    /// <summary>
    /// The dead-letter subject is the dead-letter prefix followed by the whole original subject.
    /// </summary>
    /// <param name="prefix">The dead-letter subject prefix.</param>
    /// <param name="expected">The expected subject.</param>
    [Theory]
    [InlineData("dlq.events", "dlq.events.events.6.org-01.sales.order.placed.v1.order-12345")]
    [InlineData("dlq", "dlq.events.6.org-01.sales.order.placed.v1.order-12345")]
    public void SubjectIsPrefixDotOriginalSubject(string prefix, string expected)
    {
        Assert.Equal(expected, NatsDeadLetter.CreateSubject(prefix, Subject));
    }

    /// <summary>
    /// The header names and the reasons never change by accident: they're read by the tools that handle the
    /// dead-letter stream.
    /// </summary>
    [Fact]
    public void HeaderNamesAndReasonsAreStable()
    {
        Assert.Equal("escendit-dlq-reason", NatsDeadLetter.ReasonHeader);
        Assert.Equal("escendit-dlq-consumer", NatsDeadLetter.ConsumerHeader);
        Assert.Equal("escendit-dlq-delivered", NatsDeadLetter.DeliveredHeader);
        Assert.Equal("escendit-dlq-stream-seq", NatsDeadLetter.StreamSequenceHeader);
        Assert.Equal("delivery-failed", NatsDeadLetter.DeliveryFailedReason);
        Assert.Equal("decode-failed", NatsDeadLetter.DecodeFailedReason);
        Assert.Equal("mapping-failed", NatsDeadLetter.MappingFailedReason);
    }

    /// <summary>
    /// The headers are a copy of the original headers with the reason, the consumer, the delivery count, and the
    /// stream sequence added; the original headers aren't changed.
    /// </summary>
    [Fact]
    public void HeadersCopyOriginalAndAddReasonHeaders()
    {
        var original = new NatsHeaders { ["ce-id"] = "evt-41", ["Content-Type"] = "application/json" };

        var headers = NatsDeadLetter.CreateHeaders(original, NatsDeadLetter.DeliveryFailedReason, "nats-6", 6, 41);

        Assert.Equal("evt-41", headers["ce-id"].ToString());
        Assert.Equal("application/json", headers["Content-Type"].ToString());
        Assert.Equal("delivery-failed", headers[NatsDeadLetter.ReasonHeader].ToString());
        Assert.Equal("nats-6", headers[NatsDeadLetter.ConsumerHeader].ToString());
        Assert.Equal("6", headers[NatsDeadLetter.DeliveredHeader].ToString());
        Assert.Equal("41", headers[NatsDeadLetter.StreamSequenceHeader].ToString());
        Assert.Equal(2, original.Count);
    }

    /// <summary>
    /// A message without headers gets only the reason headers.
    /// </summary>
    [Fact]
    public void MissingOriginalHeadersGetOnlyReasonHeaders()
    {
        var headers = NatsDeadLetter.CreateHeaders(null, NatsDeadLetter.DecodeFailedReason, "nats-6", 1, 41);

        Assert.Equal(4, headers.Count);
        Assert.Equal("decode-failed", headers[NatsDeadLetter.ReasonHeader].ToString());
    }

    /// <summary>
    /// A message that was dead-lettered before and replayed keeps one value per reason header: the new one.
    /// </summary>
    [Fact]
    public void ExistingDeadLetterHeadersAreOverwritten()
    {
        var original = new NatsHeaders
        {
            [NatsDeadLetter.ReasonHeader] = "decode-failed",
            [NatsDeadLetter.ConsumerHeader] = "old",
            [NatsDeadLetter.DeliveredHeader] = "1",
            [NatsDeadLetter.StreamSequenceHeader] = "7",
        };

        var headers = NatsDeadLetter.CreateHeaders(original, NatsDeadLetter.MappingFailedReason, "nats-6", 6, 41);

        Assert.Equal(["mapping-failed"], headers[NatsDeadLetter.ReasonHeader].ToArray());
        Assert.Equal(["nats-6"], headers[NatsDeadLetter.ConsumerHeader].ToArray());
        Assert.Equal(["6"], headers[NatsDeadLetter.DeliveredHeader].ToArray());
        Assert.Equal(["41"], headers[NatsDeadLetter.StreamSequenceHeader].ToArray());
    }

    /// <summary>
    /// The JetStream publish expectations and the roll-up header are dropped: they were meant for the original
    /// stream, and would make the dead-letter publish fail every time, or roll up the dead-letter stream.
    /// </summary>
    /// <param name="name">The header name.</param>
    [Theory]
    [InlineData("Nats-Expected-Stream")]
    [InlineData("Nats-Expected-Last-Sequence")]
    [InlineData("Nats-Expected-Last-Subject-Sequence")]
    [InlineData("Nats-Expected-Last-Msg-Id")]
    [InlineData("nats-expected-stream")]
    [InlineData("Nats-Rollup")]
    public void ExpectedAndRollupHeadersAreStripped(string name)
    {
        var original = new NatsHeaders { [name] = "x", ["ce-id"] = "evt-41" };

        var headers = NatsDeadLetter.CreateHeaders(original, NatsDeadLetter.DeliveryFailedReason, "nats-6", 6, 41);

        Assert.False(headers.ContainsKey(name));
        Assert.True(headers.ContainsKey("ce-id"));
    }

    /// <summary>
    /// The message ID is kept, so the dead-letter stream drops a repeated dead-letter publish of the same message.
    /// </summary>
    [Fact]
    public void MessageIdIsKept()
    {
        var original = new NatsHeaders { ["Nats-Msg-Id"] = "evt-41" };

        var headers = NatsDeadLetter.CreateHeaders(original, NatsDeadLetter.DeliveryFailedReason, "nats-6", 6, 41);

        Assert.Equal("evt-41", headers["Nats-Msg-Id"].ToString());
    }

    /// <summary>
    /// The numbers are formatted with the invariant culture, whatever the current culture.
    /// </summary>
    [Fact]
    public void NumbersUseInvariantCulture()
    {
        var culture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = new CultureInfo("ar-SA");

            var headers = NatsDeadLetter.CreateHeaders(
                null,
                NatsDeadLetter.DeliveryFailedReason,
                "nats-6",
                1234567,
                9876543210);

            Assert.Equal("1234567", headers[NatsDeadLetter.DeliveredHeader].ToString());
            Assert.Equal("9876543210", headers[NatsDeadLetter.StreamSequenceHeader].ToString());
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }
}
