// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using System.Globalization;
using System.Runtime.CompilerServices;

/// <summary>
/// Validation of NATS subject tokens.
/// </summary>
/// <remarks>
/// <para>
/// A token is one <c>.</c>-separated part of a subject. It must be non-empty and must not contain <c>.</c>,
/// whitespace (<see cref="char.IsWhiteSpace(char)"/>), <c>*</c>, or <c>&gt;</c>. Any of these would change the
/// structure of the subject or turn it into a wildcard.
/// </para>
/// <para>
/// Invisible format characters (<see cref="UnicodeCategory.Format"/>, such as U+200B zero width space, U+FEFF, or
/// bidirectional overrides) are rejected too: they don't change the structure, but they make two different subjects
/// look the same.
/// </para>
/// </remarks>
internal static class SubjectToken
{
    /// <summary>
    /// The separator between subject tokens.
    /// </summary>
    internal const char Separator = '.';

    /// <summary>
    /// Returns whether the value is a valid subject token.
    /// </summary>
    /// <param name="token">The token.</param>
    /// <returns><see langword="true"/> if the token is valid; <see langword="false"/> if it is
    /// <see langword="null"/>, empty, or contains an invalid character.</returns>
    public static bool IsValid(string? token) => token is not null && GetViolation(token) is null;

    /// <summary>
    /// Throws if the value is not a valid subject token.
    /// </summary>
    /// <param name="token">The token.</param>
    /// <param name="paramName">The parameter name; defaults to the argument expression.</param>
    /// <exception cref="ArgumentNullException"><paramref name="token"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="token"/> is empty or contains an invalid character.</exception>
    public static void ThrowIfInvalid(string? token, [CallerArgumentExpression(nameof(token))] string? paramName = null)
    {
        ArgumentNullException.ThrowIfNull(token, paramName);

        var violation = GetViolation(token);
        if (violation is not null)
        {
            throw new ArgumentException($"Subject token '{token}' {violation}.", paramName);
        }
    }

    /// <summary>
    /// Throws if the value is not a valid <c>.</c>-separated sequence of subject tokens, such as <c>dlq.events</c>.
    /// </summary>
    /// <param name="value">The value.</param>
    /// <param name="paramName">The parameter name; defaults to the argument expression.</param>
    /// <exception cref="ArgumentNullException"><paramref name="value"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="value"/> is empty, or one of its tokens is invalid
    /// (including an empty token from a leading, trailing, or doubled <c>.</c>).</exception>
    public static void ThrowIfInvalidSubject(string? value, [CallerArgumentExpression(nameof(value))] string? paramName = null)
    {
        ArgumentNullException.ThrowIfNull(value, paramName);

        var violation = GetSubjectViolation(value);
        if (violation is not null)
        {
            throw new ArgumentException($"Subject '{value}' has a token that {violation}.", paramName);
        }
    }

    /// <summary>
    /// Describes why a <c>.</c>-separated sequence of subject tokens is invalid.
    /// </summary>
    /// <param name="value">The value.</param>
    /// <returns>Why its first invalid token is invalid (an empty value, or a leading, trailing, or doubled <c>.</c>,
    /// gives an empty token), or <see langword="null"/> if every token is valid.</returns>
    internal static string? GetSubjectViolation(ReadOnlySpan<char> value)
    {
        foreach (var range in value.Split(Separator))
        {
            var violation = GetViolation(value[range]);
            if (violation is not null)
            {
                return violation;
            }
        }

        return null;
    }

    /// <summary>
    /// Describes why a token is invalid.
    /// </summary>
    /// <param name="token">The token.</param>
    /// <returns>The reason, or <see langword="null"/> if the token is valid.</returns>
    internal static string? GetViolation(ReadOnlySpan<char> token)
    {
        if (token.IsEmpty)
        {
            return "is empty";
        }

        foreach (var c in token)
        {
            if (c is Separator or '*' or '>')
            {
                return $"contains '{c}'";
            }

            if (char.IsWhiteSpace(c))
            {
                return string.Create(CultureInfo.InvariantCulture, $"contains whitespace (U+{(int)c:X4})");
            }

            if (char.GetUnicodeCategory(c) == UnicodeCategory.Format)
            {
                return string.Create(CultureInfo.InvariantCulture, $"contains an invisible character (U+{(int)c:X4})");
            }
        }

        return null;
    }
}
