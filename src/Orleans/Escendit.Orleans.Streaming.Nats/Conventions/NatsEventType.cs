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
    /// What is wrong with an event type.
    /// </summary>
    private enum EventTypeViolation
    {
        /// <summary>
        /// Nothing: the event type is valid.
        /// </summary>
        None,

        /// <summary>
        /// It doesn't have exactly four tokens.
        /// </summary>
        Shape,

        /// <summary>
        /// A token isn't a valid subject token.
        /// </summary>
        Token,

        /// <summary>
        /// The last token isn't <c>v{major}</c>.
        /// </summary>
        MajorVersion,
    }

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
        var violation = GetViolation(type, typePrefix);
        if (violation is not null)
        {
            throw new ArgumentException(violation, paramName);
        }

        return type.AsSpan(typePrefix.Length);
    }

    /// <summary>
    /// Describes why a CloudEvent <c>type</c> is invalid: why it doesn't start with the prefix, or isn't
    /// <c>{domain}.{entity}.{event}.v{major}</c> after it.
    /// </summary>
    /// <param name="type">The CloudEvent <c>type</c>.</param>
    /// <param name="typePrefix">The prefix the type must start with.</param>
    /// <returns>The reason, which names the type, or <see langword="null"/> if the type is valid.</returns>
    public static string? GetViolation(string type, string typePrefix)
    {
        if (!type.StartsWith(typePrefix, StringComparison.Ordinal))
        {
            return $"CloudEvent type '{type}' does not start with the type prefix '{typePrefix}'.";
        }

        return Check(type.AsSpan(typePrefix.Length), out var tokenViolation, out _, out _) switch
        {
            EventTypeViolation.None => null,
            EventTypeViolation.Shape => $"CloudEvent type '{type}' must be '{typePrefix}<domain>.<entity>.<event>.v<major>'.",
            EventTypeViolation.Token => $"CloudEvent type '{type}' has a token that {tokenViolation}.",
            _ => $"CloudEvent type '{type}' must end with '.v<major>', where <major> is an ASCII number without leading zeros.",
        };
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
    public static bool TryGetDomainAndEntity(ReadOnlySpan<char> eventType, out Range domain, out Range entity) =>
        Check(eventType, out _, out domain, out entity) == EventTypeViolation.None;

    /// <summary>
    /// Checks that an event type is <c>{domain}.{entity}.{event}.v{major}</c>. The one check behind
    /// <see cref="Parse"/>, <see cref="GetViolation"/>, and <see cref="TryGetDomainAndEntity"/>.
    /// </summary>
    /// <param name="eventType">The event type: a CloudEvent <c>type</c> without its prefix.</param>
    /// <param name="tokenViolation">Why the first invalid token is invalid, for <see cref="EventTypeViolation.Token"/>;
    /// otherwise, <see langword="null"/>.</param>
    /// <param name="domain">The range of the domain, if the event type is valid.</param>
    /// <param name="entity">The range of the entity, if the event type is valid.</param>
    /// <returns>What is wrong with the event type.</returns>
    private static EventTypeViolation Check(
        ReadOnlySpan<char> eventType,
        out string? tokenViolation,
        out Range domain,
        out Range entity)
    {
        tokenViolation = null;
        domain = default;
        entity = default;

        // One more slot than needed: a type with too many tokens fills it, so the count shows the excess.
        Span<Range> tokens = stackalloc Range[TokenCount + 1];
        if (eventType.Split(tokens, SubjectToken.Separator) != TokenCount)
        {
            return EventTypeViolation.Shape;
        }

        foreach (var token in tokens[..TokenCount])
        {
            tokenViolation = SubjectToken.GetViolation(eventType[token]);
            if (tokenViolation is not null)
            {
                return EventTypeViolation.Token;
            }
        }

        if (!IsMajorVersion(eventType[tokens[TokenCount - 1]]))
        {
            return EventTypeViolation.MajorVersion;
        }

        domain = tokens[0];
        entity = tokens[1];
        return EventTypeViolation.None;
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
