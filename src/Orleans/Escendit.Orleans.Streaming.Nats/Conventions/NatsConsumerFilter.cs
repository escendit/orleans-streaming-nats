// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using System.Globalization;

/// <summary>
/// Builds the filter subjects of the durable JetStream consumers, one per partition.
/// </summary>
/// <remarks>
/// The filter of partition <c>k</c> is <c>{subjectPrefix}.{k}.&gt;</c>, every subject of the partition. With an
/// additional filter, such as <c>org-01.&gt;</c>, the additional filter takes the place of the trailing
/// <c>&gt;</c>: <c>{subjectPrefix}.{k}.org-01.&gt;</c>. The format is a contract: it must match the subjects of
/// <see cref="NatsSubjectBuilder"/>, and changing it changes which messages the existing durable consumers receive,
/// so a change is a breaking change. The values are validated with the provider options, not here.
/// </remarks>
internal static class NatsConsumerFilter
{
    /// <summary>
    /// The token that matches every remaining token of a subject.
    /// </summary>
    internal const string FullWildcard = ">";

    /// <summary>
    /// Creates the filter subject of the durable consumer of a partition.
    /// </summary>
    /// <param name="subjectPrefix">The subject prefix: one or more <c>.</c>-separated subject tokens.</param>
    /// <param name="partition">The partition. Must not be negative.</param>
    /// <param name="additionalFilter">The additional filter, or <see langword="null"/> or empty for none.</param>
    /// <returns>The filter subject.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="subjectPrefix"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="partition"/> is negative.</exception>
    public static string Create(string subjectPrefix, int partition, string? additionalFilter)
    {
        ArgumentNullException.ThrowIfNull(subjectPrefix);
        ArgumentOutOfRangeException.ThrowIfNegative(partition);

        var filter = string.IsNullOrEmpty(additionalFilter) ? FullWildcard : additionalFilter;
        return string.Create(CultureInfo.InvariantCulture, $"{subjectPrefix}.{partition}.{filter}");
    }
}
