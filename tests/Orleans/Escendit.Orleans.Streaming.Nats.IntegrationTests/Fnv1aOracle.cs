// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using System.Text;

/// <summary>
/// An independent implementation of FNV-1a-32 over UTF-8, written from the specification. The tests compute expected
/// subjects with it, so an accidental change to the provider's partitioning breaks them.
/// </summary>
internal static class Fnv1aOracle
{
    private const uint OffsetBasis = 2166136261;
    private const uint Prime = 16777619;

    /// <summary>
    /// Computes the FNV-1a-32 hash of the UTF-8 bytes of a value.
    /// </summary>
    /// <param name="value">The value.</param>
    /// <returns>The hash.</returns>
    public static uint Hash(string value)
    {
        var hash = OffsetBasis;
        foreach (var b in Encoding.UTF8.GetBytes(value))
        {
            hash ^= b;
            hash = unchecked(hash * Prime);
        }

        return hash;
    }

    /// <summary>
    /// Computes the partition of a partition key.
    /// </summary>
    /// <param name="partitionKey">The partition key.</param>
    /// <param name="partitionCount">The number of partitions.</param>
    /// <returns>The partition.</returns>
    public static int Partition(string partitionKey, int partitionCount) =>
        (int)(Hash(partitionKey) % (uint)partitionCount);
}
