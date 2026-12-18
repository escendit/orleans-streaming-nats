// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Mapping;

using System.Globalization;

/// <summary>
/// The stream key of an aggregate: <c>{organization}/{aggregate-id}</c>, for example <c>org-01/order-12345</c>.
/// </summary>
/// <remarks>
/// The key splits at the first <c>/</c>: the organization can't contain <c>/</c>, but the aggregate ID can.
/// </remarks>
internal static class NatsStreamKey
{
    /// <summary>
    /// The separator between the organization and the aggregate ID.
    /// </summary>
    internal const char Separator = '/';

    /// <summary>
    /// Formats the stream key of an aggregate.
    /// </summary>
    /// <param name="organization">The organization. Must not contain <c>/</c>.</param>
    /// <param name="aggregateId">The aggregate ID.</param>
    /// <returns>The stream key.</returns>
    public static string Format(string organization, string aggregateId) =>
        string.Create(CultureInfo.InvariantCulture, $"{organization}{Separator}{aggregateId}");

    /// <summary>
    /// Returns where the organization and the aggregate ID are in a stream key.
    /// </summary>
    /// <param name="key">The stream key.</param>
    /// <param name="organization">The range of the organization in <paramref name="key"/>.</param>
    /// <param name="aggregateId">The range of the aggregate ID in <paramref name="key"/>.</param>
    /// <returns><see langword="true"/> if <paramref name="key"/> has a non-empty organization, a <c>/</c>, and a
    /// non-empty aggregate ID; otherwise, <see langword="false"/>.</returns>
    public static bool TryParse(ReadOnlySpan<char> key, out Range organization, out Range aggregateId)
    {
        var separator = key.IndexOf(Separator);
        if (separator <= 0 || separator == key.Length - 1)
        {
            organization = default;
            aggregateId = default;
            return false;
        }

        organization = ..separator;
        aggregateId = Range.StartAt(separator + 1);
        return true;
    }
}
