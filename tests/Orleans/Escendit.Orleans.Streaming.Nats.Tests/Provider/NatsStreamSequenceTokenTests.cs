// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Providers.Streams.Common;
using global::Orleans.Serialization;
using global::Orleans.Streams;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamSequenceToken"/>.
/// </summary>
public sealed class NatsStreamSequenceTokenTests : IDisposable
{
    private readonly ServiceProvider _services = new ServiceCollection().AddSerializer().BuildServiceProvider();

    /// <summary>
    /// Tokens are ordered by the watermark first, and by the redelivery index under the same watermark.
    /// </summary>
    /// <param name="leftWatermark">The watermark of the left token.</param>
    /// <param name="leftIndex">The redelivery index of the left token.</param>
    /// <param name="rightWatermark">The watermark of the right token.</param>
    /// <param name="rightIndex">The redelivery index of the right token.</param>
    /// <param name="expectedSign">The expected sign of the comparison.</param>
    [Theory]
    [InlineData(5UL, 0, 7UL, 0, -1)]
    [InlineData(7UL, 0, 5UL, 0, 1)]
    [InlineData(7UL, 0, 7UL, 0, 0)]
    [InlineData(7UL, 1, 7UL, 0, 1)]
    [InlineData(7UL, 1, 7UL, 2, -1)]
    [InlineData(7UL, 9, 8UL, 0, -1)]
    public void TokensCompareByWatermarkThenRedeliveryIndex(
        ulong leftWatermark,
        int leftIndex,
        ulong rightWatermark,
        int rightIndex,
        int expectedSign)
    {
        var left = new NatsStreamSequenceToken(leftWatermark, leftWatermark, leftIndex);
        var right = new NatsStreamSequenceToken(rightWatermark, rightWatermark, rightIndex);

        var comparison = left.CompareTo(right);

        Assert.Equal(expectedSign, Math.Sign(comparison));
        Assert.Equal(expectedSign == 0, left.Equals(right));
    }

    /// <summary>
    /// The stream sequence of the message isn't part of the ordering: a redelivered message with an older stream
    /// sequence sorts after the message that set the watermark.
    /// </summary>
    [Fact]
    public void StreamSequenceIsNotPartOfOrdering()
    {
        var newer = new NatsStreamSequenceToken(streamSequence: 20, watermark: 20, redeliveryIndex: 0);
        var redelivered = new NatsStreamSequenceToken(streamSequence: 10, watermark: 20, redeliveryIndex: 1);

        Assert.True(redelivered.Newer(newer));
        Assert.True(newer.Older(redelivered));
    }

    /// <summary>
    /// Equal tokens are equal through <see cref="object.Equals(object)"/> too, and have the same hash code.
    /// </summary>
    [Fact]
    public void EqualTokensHaveEqualHashCodes()
    {
        var token = new NatsStreamSequenceToken(10, 20, 1);
        object other = new NatsStreamSequenceToken(10, 20, 1);

        Assert.True(token.Equals(other));
        Assert.Equal(token.GetHashCode(), other.GetHashCode());
    }

    /// <summary>
    /// A token is newer than <see langword="null"/>.
    /// </summary>
    [Fact]
    public void TokenIsNewerThanNull()
    {
        var token = new NatsStreamSequenceToken(1, 1, 0);

        Assert.True(token.CompareTo(null!) > 0);
    }

    /// <summary>
    /// Tokens of another provider can't be compared, and are never equal.
    /// </summary>
    [Fact]
    public void ComparingWithOtherTokenTypeThrows()
    {
        var token = new NatsStreamSequenceToken(1, 1, 0);
        var other = new EventSequenceTokenV2(1);

        Assert.Throws<ArgumentOutOfRangeException>(() => token.CompareTo(other));
        Assert.False(token.Equals(other));
    }

    /// <summary>
    /// The watermark must fit the <see cref="long"/> <see cref="StreamSequenceToken.SequenceNumber"/>.
    /// </summary>
    [Fact]
    public void WatermarkAboveLongMaxValueThrows()
    {
        const ulong tooLarge = (ulong)long.MaxValue + 1;

        Assert.Throws<ArgumentOutOfRangeException>(() => new NatsStreamSequenceToken(1, tooLarge, 0));
    }

    /// <summary>
    /// The redelivery index can't be negative.
    /// </summary>
    [Fact]
    public void NegativeRedeliveryIndexThrows() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new NatsStreamSequenceToken(1, 1, -1));

    /// <summary>
    /// The Orleans <see cref="StreamSequenceToken.SequenceNumber"/> is the watermark, and the
    /// <see cref="StreamSequenceToken.EventIndex"/> is the redelivery index.
    /// </summary>
    [Fact]
    public void SequenceNumberIsWatermarkAndEventIndexIsRedeliveryIndex()
    {
        var token = new NatsStreamSequenceToken(streamSequence: 10, watermark: 20, redeliveryIndex: 3);

        Assert.Equal(10UL, token.StreamSequence);
        Assert.Equal(20UL, token.Watermark);
        Assert.Equal(20L, token.SequenceNumber);
        Assert.Equal(3, token.RedeliveryIndex);
        Assert.Equal(3, token.EventIndex);
    }

    /// <summary>
    /// A token survives a round trip through the Orleans serializer with all its values.
    /// </summary>
    [Fact]
    public void TokenSurvivesOrleansSerializationRoundTrip()
    {
        var token = new NatsStreamSequenceToken(streamSequence: 10, watermark: 20, redeliveryIndex: 3);
        var serializer = _services.GetRequiredService<Serializer>();

        var copy = serializer.Deserialize<StreamSequenceToken>(serializer.SerializeToArray<StreamSequenceToken>(token));

        var natsCopy = Assert.IsType<NatsStreamSequenceToken>(copy);
        Assert.Equal(10UL, natsCopy.StreamSequence);
        Assert.Equal(20UL, natsCopy.Watermark);
        Assert.Equal(3, natsCopy.RedeliveryIndex);
        Assert.Equal(token, natsCopy);
    }

    /// <inheritdoc />
    public void Dispose() => _services.Dispose();
}
