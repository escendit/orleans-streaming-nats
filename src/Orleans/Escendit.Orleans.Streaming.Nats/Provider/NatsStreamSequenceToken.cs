// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using System.Globalization;
using global::Orleans;
using global::Orleans.Streams;

/// <summary>
/// The sequence token of an event delivered by the NATS JetStream stream provider: a watermark token.
/// </summary>
/// <remarks>
/// <para>
/// Orleans' queue cache and its resume handshake expect the tokens of a queue to grow. JetStream redelivers a message
/// that wasn't acked with its original stream sequence, which is older than the messages delivered after it. So the
/// token isn't ordered by <see cref="StreamSequence"/>, but by the receiver's <see cref="Watermark"/>, the highest
/// stream sequence it has fetched, and then by <see cref="RedeliveryIndex"/>:
/// </para>
/// <list type="bullet">
/// <item><description>A message in order (stream sequence <c>s</c> above the watermark) gets <c>(s, s, 0)</c> and
/// raises the watermark to <c>s</c>.</description></item>
/// <item><description>A redelivered message (stream sequence <c>s</c> at or below the watermark <c>w</c>) gets
/// <c>(s, w, i)</c>, with <c>i</c> one more than the last redelivery index under <c>w</c>.</description></item>
/// </list>
/// <para>
/// A receiver starts its watermark at the consumer's last delivered stream sequence, so a receiver that takes over a
/// queue never gives a new message a token below the previous receiver's. A redelivery right after a takeover can
/// still get a token equal to one the previous receiver issued under the same watermark; a consumer that resumes at
/// exactly that token skips it.
/// </para>
/// <para>
/// <see cref="StreamSequenceToken.SequenceNumber"/> is the watermark, and <see cref="StreamSequenceToken.EventIndex"/>
/// is the redelivery index. The serialized layout is part of the wire format: never renumber the <c>[Id]</c>s.
/// </para>
/// </remarks>
[GenerateSerializer]
[Alias("Escendit.Orleans.Streaming.Nats.NatsStreamSequenceToken")]
internal sealed class NatsStreamSequenceToken : StreamSequenceToken
{
    /// <summary>
    /// Initializes a new instance of the <see cref="NatsStreamSequenceToken"/> class.
    /// </summary>
    /// <param name="streamSequence">The JetStream stream sequence of the message.</param>
    /// <param name="watermark">The highest stream sequence the receiver had fetched when it fetched the message. Must
    /// not be greater than <see cref="long.MaxValue"/>.</param>
    /// <param name="redeliveryIndex">0 for a message in order; the count of redeliveries under
    /// <paramref name="watermark"/> otherwise. Must not be negative.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="watermark"/> is greater than
    /// <see cref="long.MaxValue"/>, or <paramref name="redeliveryIndex"/> is negative.</exception>
    public NatsStreamSequenceToken(ulong streamSequence, ulong watermark, int redeliveryIndex)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(watermark, (ulong)long.MaxValue);
        ArgumentOutOfRangeException.ThrowIfNegative(redeliveryIndex);

        StreamSequence = streamSequence;
        SequenceNumber = (long)watermark;
        EventIndex = redeliveryIndex;
    }

    /// <summary>
    /// Gets the JetStream stream sequence of the message. It identifies the message, but isn't part of the ordering.
    /// </summary>
    /// <value>The stream sequence.</value>
    [Id(0)]
    public ulong StreamSequence { get; private set; }

    /// <summary>
    /// Gets or sets the watermark: the first part of the ordering. Set only by the constructor.
    /// </summary>
    /// <value>The watermark, as a <see cref="long"/>.</value>
    [Id(1)]
    public override long SequenceNumber { get; protected set; }

    /// <summary>
    /// Gets or sets the redelivery index: the second part of the ordering. Set only by the constructor.
    /// </summary>
    /// <value>The redelivery index.</value>
    [Id(2)]
    public override int EventIndex { get; protected set; }

    /// <summary>
    /// Gets the highest stream sequence the receiver had fetched when it fetched the message.
    /// </summary>
    /// <value>The watermark.</value>
    public ulong Watermark => (ulong)SequenceNumber;

    /// <summary>
    /// Gets the number of redeliveries under <see cref="Watermark"/> up to this message.
    /// </summary>
    /// <value>0 for a message in order.</value>
    public int RedeliveryIndex => EventIndex;

    /// <inheritdoc />
    public override bool Equals(StreamSequenceToken? other) =>
        other is NatsStreamSequenceToken token
        && token.SequenceNumber == SequenceNumber
        && token.EventIndex == EventIndex;

    /// <inheritdoc />
    public override bool Equals(object? obj) => obj is StreamSequenceToken token && Equals(token);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(SequenceNumber, EventIndex);

    /// <inheritdoc />
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="other"/> isn't a
    /// <see cref="NatsStreamSequenceToken"/>.</exception>
    public override int CompareTo(StreamSequenceToken? other)
    {
        if (other is null)
        {
            return 1;
        }

        if (other is not NatsStreamSequenceToken token)
        {
            throw new ArgumentOutOfRangeException(
                nameof(other),
                $"A NATS sequence token can't be compared with a '{other.GetType().FullName}'.");
        }

        var comparison = SequenceNumber.CompareTo(token.SequenceNumber);
        return comparison != 0 ? comparison : EventIndex.CompareTo(token.EventIndex);
    }

    /// <inheritdoc />
    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"[{nameof(NatsStreamSequenceToken)}: StreamSequence={StreamSequence}, Watermark={Watermark}, RedeliveryIndex={RedeliveryIndex}]");
}
