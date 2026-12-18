// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using System.Globalization;
using System.Text;

/// <summary>
/// Validation of NATS JetStream stream and consumer names.
/// </summary>
/// <remarks>
/// <para>
/// A name follows the <see cref="SubjectToken"/> rules: it must be non-empty and must not contain <c>.</c>,
/// <c>*</c>, <c>&gt;</c>, whitespace, or invisible format characters.
/// </para>
/// <para>
/// On top of that, the NATS server rejects <c>/</c> and <c>\</c> (names become file names on the server), and
/// names longer than <see cref="MaxLength"/> UTF-8 bytes. Control characters are rejected too.
/// </para>
/// </remarks>
internal static class NatsName
{
    /// <summary>
    /// The maximum length of a name, in UTF-8 bytes (<c>JSMaxNameLen</c> in the NATS server).
    /// </summary>
    internal const int MaxLength = 255;

    /// <summary>
    /// Describes why a name is invalid.
    /// </summary>
    /// <param name="name">The name.</param>
    /// <returns>The reason, or <see langword="null"/> if the name is valid.</returns>
    internal static string? GetViolation(ReadOnlySpan<char> name)
    {
        var violation = SubjectToken.GetViolation(name);
        if (violation is not null)
        {
            return violation;
        }

        foreach (var c in name)
        {
            if (c is '/' or '\\')
            {
                return $"contains '{c}'";
            }

            if (char.IsControl(c))
            {
                return string.Create(CultureInfo.InvariantCulture, $"contains a control character (U+{(int)c:X4})");
            }
        }

        if (Encoding.UTF8.GetByteCount(name) > MaxLength)
        {
            return string.Create(CultureInfo.InvariantCulture, $"is longer than {MaxLength} UTF-8 bytes");
        }

        return null;
    }
}
