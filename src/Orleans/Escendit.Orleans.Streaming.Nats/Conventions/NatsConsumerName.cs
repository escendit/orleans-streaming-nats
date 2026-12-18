// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using System.Globalization;

/// <summary>
/// Builds the names of the durable JetStream consumers, one per partition.
/// </summary>
/// <remarks>
/// The name is <c>{partition}</c> when the consumer prefix is empty, and <c>{consumerPrefix}-{partition}</c>
/// otherwise, for example <c>domain-server-6</c>. The format is a contract: durable consumers are found by name, so
/// changing it orphans the existing consumers and their acknowledgement state. A change is a breaking change.
/// </remarks>
internal static class NatsConsumerName
{
    /// <summary>
    /// The separator between the consumer prefix and the partition.
    /// </summary>
    internal const char Separator = '-';

    /// <summary>
    /// Creates the name of the durable consumer of a partition.
    /// </summary>
    /// <param name="consumerPrefix">The consumer prefix; empty for none.</param>
    /// <param name="partition">The partition. Must not be negative.</param>
    /// <returns>The consumer name.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="consumerPrefix"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="partition"/> is negative.</exception>
    public static string Create(string consumerPrefix, int partition)
    {
        ArgumentNullException.ThrowIfNull(consumerPrefix);
        ArgumentOutOfRangeException.ThrowIfNegative(partition);

        return consumerPrefix.Length == 0
            ? partition.ToString(CultureInfo.InvariantCulture)
            : string.Create(CultureInfo.InvariantCulture, $"{consumerPrefix}{Separator}{partition}");
    }
}
