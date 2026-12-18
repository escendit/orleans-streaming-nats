// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;
using System.Text.Unicode;

/// <summary>
/// Encodes and decodes CloudEvent attribute values in NATS header values, as the CloudEvents NATS protocol binding
/// defines it.
/// </summary>
/// <remarks>
/// <para>
/// NATS header values can only hold printable US-ASCII. <see cref="Encode(string)"/> percent-encodes the UTF-8 bytes
/// of space, double quote, percent, and every character outside U+0021–U+007E, with upper-case hex. A surrogate pair
/// is one character.
/// </para>
/// <para>
/// <see cref="TryDecode(string, out string?)"/> first removes optional whitespace around the value and unescapes an
/// RFC 7230 quoted string, for compatibility with older encoders. It then performs a single round of
/// percent-decoding. It accepts lower-case hex and characters that didn't need encoding, and rejects control
/// characters (including a tab inside the value), broken percent sequences, and bytes that aren't valid UTF-8, such
/// as the overlong <c>%C0%A0</c>.
/// </para>
/// </remarks>
internal static class NatsHeaderValueEncoding
{
    private const char Percent = '%';
    private const char DoubleQuote = '"';
    private const char Backslash = '\\';
    private const char Space = ' ';
    private const char Tab = '\t';
    private const char FirstUnencoded = '!';
    private const char LastUnencoded = '~';
    private const string UpperHexDigits = "0123456789ABCDEF";

    /// <summary>
    /// The characters that are written as they are: U+0021–U+007E without double quote and percent.
    /// </summary>
    private static readonly SearchValues<char> Unencoded = SearchValues.Create(
        "!#$&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~");

    /// <summary>
    /// Encodes a value for a NATS header.
    /// </summary>
    /// <param name="value">The canonical string representation of the attribute value.</param>
    /// <returns>The header value: printable US-ASCII without space or double quote.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="value"/> is <see langword="null"/>.</exception>
    public static string Encode(string value)
    {
        ArgumentNullException.ThrowIfNull(value);

        if (!NeedsEncoding(value))
        {
            return value;
        }

        var builder = new StringBuilder(value.Length * 3);
        Span<byte> utf8 = stackalloc byte[4];
        foreach (var rune in value.EnumerateRunes())
        {
            if (rune.IsAscii && !NeedsEncoding((char)rune.Value))
            {
                builder.Append((char)rune.Value);
                continue;
            }

            var length = rune.EncodeToUtf8(utf8);
            foreach (var b in utf8[..length])
            {
                builder.Append(Percent).Append(UpperHexDigits[b >> 4]).Append(UpperHexDigits[b & 0xF]);
            }
        }

        return builder.ToString();
    }

    /// <summary>
    /// Decodes a NATS header value.
    /// </summary>
    /// <param name="headerValue">The header value.</param>
    /// <param name="value">The decoded value, or <see langword="null"/> if the header value is malformed.</param>
    /// <returns><see langword="true"/> if the header value is well-formed.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="headerValue"/> is <see langword="null"/>.</exception>
    public static bool TryDecode(string headerValue, [NotNullWhen(true)] out string? value)
    {
        ArgumentNullException.ThrowIfNull(headerValue);

        value = null;
        var trimmed = headerValue.AsSpan().Trim([Space, Tab]);
        foreach (var c in trimmed)
        {
            if (c is < Space or > LastUnencoded)
            {
                return false;
            }
        }

        if (trimmed.Length > 0 && trimmed[0] == DoubleQuote)
        {
            if (!TryUnquote(trimmed, out var unquoted))
            {
                return false;
            }

            return TryPercentDecode(unquoted, out value);
        }

        return TryPercentDecode(trimmed, out value);
    }

    private static bool NeedsEncoding(string value) => value.AsSpan().ContainsAnyExcept(Unencoded);

    private static bool NeedsEncoding(char c) =>
        c is < FirstUnencoded or > LastUnencoded or DoubleQuote or Percent;

    /// <summary>
    /// Unescapes an RFC 7230 quoted string: the value between the double quotes, with each backslash escape replaced
    /// by the character it escapes.
    /// </summary>
    private static bool TryUnquote(ReadOnlySpan<char> quoted, out string unquoted)
    {
        var builder = new StringBuilder(quoted.Length);
        var i = 1;
        while (i < quoted.Length)
        {
            var c = quoted[i];
            if (c == DoubleQuote)
            {
                unquoted = builder.ToString();
                return i == quoted.Length - 1;
            }

            if (c == Backslash)
            {
                if (i + 1 == quoted.Length)
                {
                    break;
                }

                builder.Append(quoted[i + 1]);
                i += 2;
            }
            else
            {
                builder.Append(c);
                i++;
            }
        }

        unquoted = string.Empty;
        return false;
    }

    private static bool TryPercentDecode(ReadOnlySpan<char> encoded, [NotNullWhen(true)] out string? value)
    {
        value = null;
        if (encoded.IndexOf(Percent) < 0)
        {
            value = encoded.ToString();
            return true;
        }

        var bytes = new byte[encoded.Length];
        var count = 0;
        var i = 0;
        while (i < encoded.Length)
        {
            if (encoded[i] != Percent)
            {
                bytes[count++] = (byte)encoded[i];
                i++;
                continue;
            }

            if (i + 2 >= encoded.Length
                || !byte.TryParse(encoded.Slice(i + 1, 2), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var b))
            {
                return false;
            }

            bytes[count++] = b;
            i += 3;
        }

        var utf8 = bytes.AsSpan(0, count);
        if (!Utf8.IsValid(utf8))
        {
            return false;
        }

        value = Encoding.UTF8.GetString(utf8);
        return true;
    }
}
