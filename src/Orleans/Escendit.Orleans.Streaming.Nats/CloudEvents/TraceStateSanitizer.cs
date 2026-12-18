// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

/// <summary>
/// Applies the W3C Trace Context limits to a <c>tracestate</c> before the provider puts it on a span or a header.
/// </summary>
/// <remarks>
/// <para>
/// A <c>tracestate</c> comes from whoever published the message, or from the caller's activity, so it isn't trusted.
/// The rules are the ones of the OpenTelemetry .NET <c>TraceContextPropagator</c>, and they aren't configurable,
/// because they belong to the protocol:
/// </para>
/// <list type="bullet">
/// <item><description>Optional whitespace around entries is removed, and empty entries are skipped.</description></item>
/// <item><description>A key starts with a lowercase letter or a digit, and has up to 256 characters out of
/// <c>a-z 0-9 _ - * / @</c>. A value has 1 to 256 printable ASCII characters, without <c>,</c> or <c>=</c>, and
/// doesn't end with a space. One malformed entry, or more than 32 entries, drops the whole
/// <c>tracestate</c>.</description></item>
/// <item><description>Of the entries with the same key, only the first is kept.</description></item>
/// <item><description>Longer than 512 characters, whole entries are removed: those longer than 128 characters first,
/// starting from the end, then the last entries, until it fits.</description></item>
/// </list>
/// <para>
/// Dropping the <c>tracestate</c> never drops the <c>traceparent</c>.
/// </para>
/// </remarks>
internal static class TraceStateSanitizer
{
    /// <summary>
    /// The maximum number of entries.
    /// </summary>
    internal const int MaxEntries = 32;

    /// <summary>
    /// The maximum length of the whole <c>tracestate</c>, commas included.
    /// </summary>
    internal const int MaxLength = 512;

    /// <summary>
    /// The length above which an entry is removed first when the <c>tracestate</c> is too long.
    /// </summary>
    internal const int LargeEntryLength = 128;

    /// <summary>
    /// The maximum length of a key.
    /// </summary>
    internal const int MaxKeyLength = 256;

    /// <summary>
    /// The maximum length of a value.
    /// </summary>
    internal const int MaxValueLength = 256;

    /// <summary>
    /// Applies the limits to a <c>tracestate</c>.
    /// </summary>
    /// <param name="traceState">The <c>tracestate</c>, or <see langword="null"/>.</param>
    /// <returns>The normalized <c>tracestate</c>, or <see langword="null"/> if it's missing, has no entries, or is
    /// malformed.</returns>
    public static string? Sanitize(string? traceState)
    {
        if (string.IsNullOrEmpty(traceState))
        {
            return null;
        }

        var entries = new List<string>();
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var member in traceState.Split(','))
        {
            var entry = member.Trim(' ', '\t');
            if (entry.Length == 0)
            {
                continue;
            }

            var separator = entry.IndexOf('=', StringComparison.Ordinal);
            if (separator < 0 || !IsKey(entry.AsSpan(0, separator)) || !IsValue(entry.AsSpan(separator + 1)))
            {
                return null;
            }

            if (keys.Add(entry[..separator]))
            {
                entries.Add(entry);
            }

            if (entries.Count > MaxEntries)
            {
                return null;
            }
        }

        Truncate(entries);
        return entries.Count == 0 ? null : string.Join(',', entries);
    }

    private static void Truncate(List<string> entries)
    {
        var length = entries.Sum(entry => entry.Length) + entries.Count - 1;
        for (var index = entries.Count - 1; index >= 0 && length > MaxLength; index--)
        {
            if (entries[index].Length > LargeEntryLength)
            {
                length -= entries[index].Length + 1;
                entries.RemoveAt(index);
            }
        }

        while (entries.Count > 0 && length > MaxLength)
        {
            length -= entries[^1].Length + 1;
            entries.RemoveAt(entries.Count - 1);
        }
    }

    private static bool IsKey(ReadOnlySpan<char> key)
    {
        if (key.Length is 0 or > MaxKeyLength || !(char.IsAsciiLetterLower(key[0]) || char.IsAsciiDigit(key[0])))
        {
            return false;
        }

        foreach (var c in key)
        {
            if (!(char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c is '_' or '-' or '*' or '/' or '@'))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsValue(ReadOnlySpan<char> value)
    {
        if (value.Length is 0 or > MaxValueLength || value[^1] == ' ')
        {
            return false;
        }

        foreach (var c in value)
        {
            if (c is < ' ' or > '~' or ',' or '=')
            {
                return false;
            }
        }

        return true;
    }
}
