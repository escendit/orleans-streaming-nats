// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.CloudEvents;

using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsHeaderValueEncoding"/>.
/// </summary>
public class NatsHeaderValueEncodingTests
{
    /// <summary>
    /// Gets values to encode and decode back, covering ASCII, non-ASCII, emoji, and the characters that must be
    /// encoded.
    /// </summary>
    /// <returns>The values.</returns>
    public static TheoryData<string> RoundTripValues() =>
    [
        string.Empty,
        "com.escendit.sales.order.placed.v1",
        "Zürich",
        "Euro € 😀",
        "100% \"quoted\"",
        "日本語",
        "tab\tand\u007Fdelete",
    ];

    /// <summary>
    /// Gets header values with a broken percent sequence.
    /// </summary>
    /// <returns>The header values.</returns>
    public static TheoryData<string> InvalidPercentSequences() =>
    [
        "%",
        "abc%",
        "%4",
        "%ZZ",
        "%4G",
        "%%41",
    ];

    /// <summary>
    /// Gets header values whose percent-decoded bytes aren't valid UTF-8.
    /// </summary>
    /// <returns>The header values.</returns>
    public static TheoryData<string> InvalidUtf8() =>
    [
        "%C0%A0",
        "%FF",
        "%E2%82",
        "%80",
        "%ED%A0%80",
    ];

    /// <summary>
    /// Gets header values that aren't printable US-ASCII, which a NATS header value can't contain.
    /// </summary>
    /// <returns>The header values.</returns>
    public static TheoryData<string> NonAsciiHeaderValues() =>
    [
        "Zürich",
        "line\nbreak",
        "😀",
    ];

    /// <summary>
    /// Printable US-ASCII other than space, double quote, and percent stays as it is.
    /// </summary>
    [Fact]
    public void PrintableAsciiIsNotEncoded()
    {
        // Arrange
        var value = "!#$&'()*+,-./0123456789:;<=>?@AZ[\\]^_`az{|}~";

        // Act
        var encoded = NatsHeaderValueEncoding.Encode(value);

        // Assert
        Assert.Equal(value, encoded);
    }

    /// <summary>
    /// Space, double quote, and percent are percent-encoded.
    /// </summary>
    [Fact]
    public void SpaceDoubleQuoteAndPercentAreEncoded()
    {
        // Act
        var encoded = NatsHeaderValueEncoding.Encode("a b\"c%d");

        // Assert
        Assert.Equal("a%20b%22c%25d", encoded);
    }

    /// <summary>
    /// Non-ASCII characters are encoded as their UTF-8 bytes in upper-case hex, and a surrogate pair is one
    /// character. This is the example from the CloudEvents NATS protocol binding.
    /// </summary>
    [Fact]
    public void EuroAndEmojiAreEncodedAsUpperCaseUtf8Bytes()
    {
        // Act
        var encoded = NatsHeaderValueEncoding.Encode("Euro € 😀");

        // Assert
        Assert.Equal("Euro%20%E2%82%AC%20%F0%9F%98%80", encoded);
    }

    /// <summary>
    /// Control characters are encoded, as the binding recommends.
    /// </summary>
    [Fact]
    public void ControlCharactersAreEncoded()
    {
        // Act
        var encoded = NatsHeaderValueEncoding.Encode("a\tb\u007Fc\u0085d");

        // Assert
        Assert.Equal("a%09b%7Fc%C2%85d", encoded);
    }

    /// <summary>
    /// An encoded value has only printable US-ASCII characters, so it's a valid NATS header value.
    /// </summary>
    /// <param name="value">The value.</param>
    [Theory]
    [MemberData(nameof(RoundTripValues))]
    public void EncodedValueIsPrintableAsciiWithoutSpaceOrQuote(string value)
    {
        // Act
        var encoded = NatsHeaderValueEncoding.Encode(value);

        // Assert
        Assert.All(encoded, c => Assert.InRange(c, '!', '~'));
        Assert.DoesNotContain('"', encoded);
    }

    /// <summary>
    /// Decoding an encoded value gives back the original value.
    /// </summary>
    /// <param name="value">The value.</param>
    [Theory]
    [MemberData(nameof(RoundTripValues))]
    public void DecodeReversesEncode(string value)
    {
        // Arrange
        var encoded = NatsHeaderValueEncoding.Encode(value);

        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode(encoded, out var actual);

        // Assert
        Assert.True(decoded);
        Assert.Equal(value, actual);
    }

    /// <summary>
    /// Decoding accepts lower-case hex and characters that didn't need to be encoded.
    /// </summary>
    [Fact]
    public void DecodeAcceptsLowerCaseHexAndUnnecessaryEncoding()
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode("%41b%63%e2%82%ac", out var value);

        // Assert
        Assert.True(decoded);
        Assert.Equal("Abc€", value);
    }

    /// <summary>
    /// Decoding unescapes an RFC 7230 quoted string, including backslash escapes, before it percent-decodes the
    /// value, for compatibility with older encoders.
    /// </summary>
    [Fact]
    public void DecodeUnescapesDoubleQuotedValues()
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode("\"a b \\\"c\\\\ %E2%82%AC\"", out var value);

        // Assert
        Assert.True(decoded);
        Assert.Equal("a b \"c\\ €", value);
    }

    /// <summary>
    /// Decoding performs a single round of percent-decoding.
    /// </summary>
    [Fact]
    public void DecodePercentDecodesOnlyOnce()
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode("%2541", out var value);

        // Assert
        Assert.True(decoded);
        Assert.Equal("%41", value);
    }

    /// <summary>
    /// A truncated or non-hex percent sequence is rejected.
    /// </summary>
    /// <param name="headerValue">The header value.</param>
    [Theory]
    [MemberData(nameof(InvalidPercentSequences))]
    public void DecodeRejectsInvalidPercentSequences(string headerValue)
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode(headerValue, out var value);

        // Assert
        Assert.False(decoded);
        Assert.Null(value);
    }

    /// <summary>
    /// Bytes that aren't valid UTF-8 are rejected, including the overlong encoding <c>%C0%A0</c> from the binding,
    /// a lone continuation byte, a truncated sequence, and an encoded surrogate.
    /// </summary>
    /// <param name="headerValue">The header value.</param>
    [Theory]
    [MemberData(nameof(InvalidUtf8))]
    public void DecodeRejectsInvalidUtf8(string headerValue)
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode(headerValue, out var value);

        // Assert
        Assert.False(decoded);
        Assert.Null(value);
    }

    /// <summary>
    /// A quoted string without its closing quote, or with a trailing backslash, is rejected.
    /// </summary>
    /// <param name="headerValue">The header value.</param>
    [Theory]
    [InlineData("\"abc")]
    [InlineData("\"abc\\\"")]
    [InlineData("\"abc\\")]
    [InlineData("\"")]
    public void DecodeRejectsUnterminatedQuotedString(string headerValue)
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode(headerValue, out var value);

        // Assert
        Assert.False(decoded);
        Assert.Null(value);
    }

    /// <summary>
    /// A raw header value with characters outside printable US-ASCII (other than space) is rejected: NATS
    /// header values can't contain them, so the value wasn't encoded.
    /// </summary>
    /// <param name="headerValue">The header value.</param>
    [Theory]
    [MemberData(nameof(NonAsciiHeaderValues))]
    public void DecodeRejectsNonAsciiHeaderValues(string headerValue)
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode(headerValue, out var value);

        // Assert
        Assert.False(decoded);
        Assert.Null(value);
    }

    /// <summary>
    /// Optional whitespace around the header value isn't part of the value.
    /// </summary>
    [Fact]
    public void DecodeIgnoresSurroundingWhitespace()
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode(" \tabc%20d\t ", out var value);

        // Assert
        Assert.True(decoded);
        Assert.Equal("abc d", value);
    }

    /// <summary>
    /// A tab inside the header value is rejected: the encoder always percent-encodes it, so the value wasn't
    /// encoded. Tabs around the value are still optional whitespace.
    /// </summary>
    /// <param name="headerValue">The header value.</param>
    [Theory]
    [InlineData("a\tb")]
    [InlineData(" a\tb ")]
    [InlineData("\"a\tb\"")]
    public void DecodeRejectsTabInsideValue(string headerValue)
    {
        // Act
        var decoded = NatsHeaderValueEncoding.TryDecode(headerValue, out var value);

        // Assert
        Assert.False(decoded);
        Assert.Null(value);
    }
}
