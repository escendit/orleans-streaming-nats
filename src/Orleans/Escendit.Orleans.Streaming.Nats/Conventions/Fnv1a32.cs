// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

/// <summary>
/// FNV-1a-32 hashing and partitioning.
/// </summary>
internal static class Fnv1a32
{
    /// <summary>
    /// The FNV-1a-32 offset basis: the hash of the empty input.
    /// </summary>
    internal const uint OffsetBasis = 0x811C9DC5;

    /// <summary>
    /// The FNV-1a-32 prime.
    /// </summary>
    internal const uint Prime = 0x01000193;

    /// <summary>
    /// Computes the FNV-1a-32 hash of the given bytes.
    /// </summary>
    /// <param name="data">The bytes to hash.</param>
    /// <returns>The 32-bit hash.</returns>
    /// <remarks>
    /// <c>h = 0x811C9DC5; for each byte b: h = (h XOR b) * 0x01000193 mod 2^32</c>.
    /// </remarks>
    public static uint Hash(ReadOnlySpan<byte> data)
    {
        var hash = OffsetBasis;
        foreach (var b in data)
        {
            hash = unchecked((hash ^ b) * Prime);
        }

        return hash;
    }

    /// <summary>
    /// Computes the partition of a partition key.
    /// </summary>
    /// <param name="partitionKey">The partition key.</param>
    /// <param name="partitionCount">The number of partitions.</param>
    /// <returns>The partition.</returns>
    public static int Partition(string partitionKey, int partitionCount) => throw new NotImplementedException();
}
