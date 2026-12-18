// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

/// <summary>
/// The rules for a CloudEvent <c>type</c>: a type prefix followed by the event type
/// <c>{domain}.{entity}.{event}.v{major}</c>.
/// </summary>
/// <remarks>
/// Every token of the event type must be a valid <see cref="SubjectToken"/>, and <c>{major}</c> is an ASCII number
/// without leading zeros, such as <c>0</c>, <c>1</c>, or <c>12</c>.
/// </remarks>
internal static class NatsEventType
{
    /// <summary>
    /// The number of tokens in an event type: <c>{domain}.{entity}.{event}.v{major}</c>.
    /// </summary>
    private const int TokenCount = 4;

    /// <summary>
    /// Returns the event type: the type without its prefix, after checking that it is
    /// <c>{domain}.{entity}.{event}.v{major}</c>.
    /// </summary>
    /// <param name="type">The CloudEvent <c>type</c>.</param>
    /// <param name="typePrefix">The prefix the type must start with.</param>
    /// <param name="paramName">The parameter name reported when the type is invalid.</param>
    /// <returns>The type without <paramref name="typePrefix"/>, for example <c>sales.order.placed.v1</c>.</returns>
    /// <exception cref="ArgumentException"><paramref name="type"/> is invalid.</exception>
    public static ReadOnlySpan<char> Parse(string type, string typePrefix, string paramName)
    {
        if (!type.StartsWith(typePrefix, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"CloudEvent type '{type}' does not start with the type prefix '{typePrefix}'.",
                paramName);
        }

        var eventType = type.AsSpan(typePrefix.Length);

        // One more slot than needed: a type with too many tokens fills it, so the count shows the excess.
        Span<Range> tokens = stackalloc Range[TokenCount + 1];
        if (eventType.Split(tokens, SubjectToken.Separator) != TokenCount)
        {
            throw new ArgumentException(
                $"CloudEvent type '{type}' must be '{typePrefix}<domain>.<entity>.<event>.v<major>'.",
                paramName);
        }

        foreach (var token in tokens[..TokenCount])
        {
            var violation = SubjectToken.GetViolation(eventType[token]);
            if (violation is not null)
            {
                throw new ArgumentException($"CloudEvent type '{type}' has a token that {violation}.", paramName);
            }
        }

        if (!IsMajorVersion(eventType[tokens[TokenCount - 1]]))
        {
            throw new ArgumentException(
                $"CloudEvent type '{type}' must end with '.v<major>', where <major> is an ASCII number without leading zeros.",
                paramName);
        }

        return eventType;
    }

    /// <summary>
    /// Returns where the domain and the entity are in an event type, if it is
    /// <c>{domain}.{entity}.{event}.v{major}</c>.
    /// </summary>
    /// <param name="eventType">The event type: a CloudEvent <c>type</c> without its prefix.</param>
    /// <param name="domain">The range of the domain in <paramref name="eventType"/>.</param>
    /// <param name="entity">The range of the entity in <paramref name="eventType"/>.</param>
    /// <returns><see langword="true"/> if <paramref name="eventType"/> is valid; otherwise,
    /// <see langword="false"/>.</returns>
    public static bool TryGetDomainAndEntity(ReadOnlySpan<char> eventType, out Range domain, out Range entity)
    {
        domain = default;
        entity = default;

        Span<Range> tokens = stackalloc Range[TokenCount + 1];
        if (eventType.Split(tokens, SubjectToken.Separator) != TokenCount)
        {
            return false;
        }

        foreach (var token in tokens[..TokenCount])
        {
            if (SubjectToken.GetViolation(eventType[token]) is not null)
            {
                return false;
            }
        }

        if (!IsMajorVersion(eventType[tokens[TokenCount - 1]]))
        {
            return false;
        }

        domain = tokens[0];
        entity = tokens[1];
        return true;
    }

    private static bool IsMajorVersion(ReadOnlySpan<char> token)
    {
        // A single number: no leading zeros, so 'v1' and 'v01' can't name the same version with different subjects.
        if (token.Length < 2 || token[0] != 'v' || (token[1] == '0' && token.Length > 2))
        {
            return false;
        }

        foreach (var c in token[1..])
        {
            if (!char.IsAsciiDigit(c))
            {
                return false;
            }
        }

        return true;
    }
}
