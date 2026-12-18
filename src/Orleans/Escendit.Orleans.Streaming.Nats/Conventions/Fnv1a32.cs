// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using System.Buffers;
using System.Text;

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
    /// Keys up to this many UTF-8 bytes are encoded on the stack; longer keys use a pooled buffer.
    /// </summary>
    private const int StackBufferSize = 256;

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
    /// Computes the partition of a partition key: FNV-1a-32 of the key's UTF-8 bytes, modulo
    /// <paramref name="partitionCount"/>.
    /// </summary>
    /// <param name="partitionKey">The partition key (the CloudEvent <c>partitionkey</c> extension).</param>
    /// <param name="partitionCount">The number of partitions. Must be at least 1.</param>
    /// <returns>The partition, in the range <c>[0, partitionCount)</c>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="partitionKey"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="partitionCount"/> is less than 1.</exception>
    /// <remarks>
    /// The result must be the same in every process and every language, because non-Orleans
    /// publishers compute it too. Never use <see cref="string.GetHashCode()"/> here: it is randomized per process.
    /// Invalid UTF-16 (lone surrogates) is encoded as U+FFFD, the same as <see cref="Encoding.UTF8"/>.
    /// </remarks>
    public static int Partition(string partitionKey, int partitionCount)
    {
        ArgumentNullException.ThrowIfNull(partitionKey);
        ArgumentOutOfRangeException.ThrowIfLessThan(partitionCount, 1);

        var hash = HashUtf8(partitionKey);
        return (int)(hash % (uint)partitionCount);
    }

    private static uint HashUtf8(string value)
    {
        var byteCount = Encoding.UTF8.GetByteCount(value);
        if (byteCount <= StackBufferSize)
        {
            Span<byte> buffer = stackalloc byte[StackBufferSize];
            var written = Encoding.UTF8.GetBytes(value, buffer);
            return Hash(buffer[..written]);
        }

        var rented = ArrayPool<byte>.Shared.Rent(byteCount);
        try
        {
            var written = Encoding.UTF8.GetBytes(value, rented);
            return Hash(rented.AsSpan(0, written));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }
}
