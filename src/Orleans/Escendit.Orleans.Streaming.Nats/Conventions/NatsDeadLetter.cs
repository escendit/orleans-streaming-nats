// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using System.Globalization;
using NATS.Client.Core;

/// <summary>
/// Builds the subject and the headers of a message moved to the dead-letter stream.
/// </summary>
/// <remarks>
/// <para>
/// A dead-lettered message keeps its body and its headers, and is published to
/// <c>{DeadLetterSubjectPrefix}.{original subject}</c>, for example
/// <c>dlq.events.events.6.org-01.sales.order.placed.v1.order-12345</c>. Four headers say why and where it came from:
/// <see cref="ReasonHeader"/>, <see cref="ConsumerHeader"/>, <see cref="DeliveredHeader"/>, and
/// <see cref="StreamSequenceHeader"/>. They replace headers of the same name, so a message that was dead-lettered
/// before and replayed has one value each.
/// </para>
/// <para>
/// The JetStream publish expectations (<c>Nats-Expected-*</c>) and <c>Nats-Rollup</c> are dropped: they were meant
/// for the original stream, and would make the dead-letter publish fail every time, or roll up the dead-letter stream.
/// <c>Nats-Msg-Id</c> is kept, so the dead-letter stream drops a repeated publish of the same message within its
/// duplicate window.
/// </para>
/// <para>
/// The subject layout, the header names, and the reasons are a contract with the tools that read the dead-letter
/// stream, so a change is a breaking change.
/// </para>
/// </remarks>
internal static class NatsDeadLetter
{
    /// <summary>
    /// The header that holds why the message was dead-lettered: one of the reasons of this class.
    /// </summary>
    internal const string ReasonHeader = "escendit-dlq-reason";

    /// <summary>
    /// The header that holds the name of the durable consumer the message came from.
    /// </summary>
    internal const string ConsumerHeader = "escendit-dlq-consumer";

    /// <summary>
    /// The header that holds how many times the message was delivered, as an invariant decimal number.
    /// </summary>
    internal const string DeliveredHeader = "escendit-dlq-delivered";

    /// <summary>
    /// The header that holds the stream sequence of the message in the event stream, as an invariant decimal number.
    /// </summary>
    internal const string StreamSequenceHeader = "escendit-dlq-stream-seq";

    /// <summary>
    /// The reason of a message whose last delivery to the stream consumers failed.
    /// </summary>
    internal const string DeliveryFailedReason = "delivery-failed";

    /// <summary>
    /// The reason of a message that can't be decoded as a CloudEvent.
    /// </summary>
    internal const string DecodeFailedReason = "decode-failed";

    /// <summary>
    /// The reason of a CloudEvent that couldn't be mapped to a stream, at its last delivery.
    /// </summary>
    internal const string MappingFailedReason = "mapping-failed";

    private const string ExpectedHeaderPrefix = "Nats-Expected-";

    private const string RollupHeader = "Nats-Rollup";

    /// <summary>
    /// Creates the dead-letter subject of a message.
    /// </summary>
    /// <param name="deadLetterSubjectPrefix">The dead-letter subject prefix: one or more <c>.</c>-separated subject
    /// tokens.</param>
    /// <param name="subject">The subject of the message.</param>
    /// <returns>The dead-letter subject.</returns>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public static string CreateSubject(string deadLetterSubjectPrefix, string subject)
    {
        ArgumentNullException.ThrowIfNull(deadLetterSubjectPrefix);
        ArgumentNullException.ThrowIfNull(subject);

        return $"{deadLetterSubjectPrefix}.{subject}";
    }

    /// <summary>
    /// Creates the headers of a dead-lettered message: a copy of its headers, without the publish expectations and
    /// the roll-up, and with the dead-letter headers set.
    /// </summary>
    /// <param name="original">The headers of the message, or <see langword="null"/> if it has none. They aren't
    /// changed.</param>
    /// <param name="reason">Why the message is dead-lettered.</param>
    /// <param name="consumerName">The durable consumer the message came from.</param>
    /// <param name="delivered">How many times the message was delivered.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <returns>The headers.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="reason"/> or <paramref name="consumerName"/> is
    /// <see langword="null"/>.</exception>
    public static NatsHeaders CreateHeaders(
        NatsHeaders? original,
        string reason,
        string consumerName,
        ulong delivered,
        ulong streamSequence)
    {
        ArgumentNullException.ThrowIfNull(reason);
        ArgumentNullException.ThrowIfNull(consumerName);

        var headers = new NatsHeaders();
        if (original is not null)
        {
            foreach (var (name, values) in original)
            {
                if (!IsDropped(name))
                {
                    headers[name] = values;
                }
            }
        }

        headers[ReasonHeader] = reason;
        headers[ConsumerHeader] = consumerName;
        headers[DeliveredHeader] = delivered.ToString(CultureInfo.InvariantCulture);
        headers[StreamSequenceHeader] = streamSequence.ToString(CultureInfo.InvariantCulture);
        return headers;
    }

    private static bool IsDropped(string name) =>
        name.StartsWith(ExpectedHeaderPrefix, StringComparison.OrdinalIgnoreCase)
        || string.Equals(name, RollupHeader, StringComparison.OrdinalIgnoreCase);
}
