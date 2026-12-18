// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

/// <summary>
/// Compares NATS subject filters.
/// </summary>
/// <remarks>
/// In a filter, <c>*</c> matches exactly one token, and <c>&gt;</c>, only allowed as the last token, matches one or
/// more tokens. The provider uses this to check that a JetStream stream captures every subject it publishes or
/// dead-letters to.
/// </remarks>
internal static class NatsSubjectFilter
{
    private const string SingleTokenWildcard = "*";

    private const string FullWildcard = NatsConsumerFilter.FullWildcard;

    /// <summary>
    /// Returns whether a filter covers a subject: whether every subject that <paramref name="subject"/> matches is
    /// also matched by <paramref name="filter"/>.
    /// </summary>
    /// <param name="filter">The filter, for example a subject of a stream: <c>events.&gt;</c>, <c>*.&gt;</c>, or
    /// <c>&gt;</c>.</param>
    /// <param name="subject">The subject, which may itself be a filter, for example <c>events.&gt;</c>.</param>
    /// <returns>
    /// <see langword="true"/> if <paramref name="filter"/> covers <paramref name="subject"/>. For example,
    /// <c>events.*.&gt;</c> covers <c>events.&gt;</c>, but <c>events.*</c> and <c>events.0.&gt;</c> don't.
    /// </returns>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public static bool Covers(string filter, string subject)
    {
        ArgumentNullException.ThrowIfNull(filter);
        ArgumentNullException.ThrowIfNull(subject);

        var filterTokens = filter.Split(SubjectToken.Separator);
        var subjectTokens = subject.Split(SubjectToken.Separator);

        for (var i = 0; i < filterTokens.Length; i++)
        {
            var filterToken = filterTokens[i];
            if (filterToken == FullWildcard)
            {
                // '>' matches one or more tokens: whatever the subject has left, as long as it has something.
                return i < subjectTokens.Length;
            }

            if (i >= subjectTokens.Length)
            {
                return false;
            }

            var subjectToken = subjectTokens[i];
            if (subjectToken == FullWildcard)
            {
                // The subject matches any number of further tokens, which only '>' covers.
                return false;
            }

            if (filterToken != SingleTokenWildcard && filterToken != subjectToken)
            {
                // A literal token covers only the same literal, never '*'.
                return false;
            }
        }

        return filterTokens.Length == subjectTokens.Length;
    }
}
