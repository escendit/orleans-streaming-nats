// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using System.Text;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="Fnv1a32"/>.
/// </summary>
public class Fnv1a32Tests
{
    /// <summary>
    /// The empty input hashes to the FNV-1a-32 offset basis.
    /// </summary>
    [Fact]
    public void HashOfEmptyInputIsOffsetBasis()
    {
        Assert.Equal(0x811C9DC5u, Fnv1a32.Hash([]));
    }

    /// <summary>
    /// The hash matches the published FNV-1a-32 test vectors.
    /// </summary>
    /// <param name="input">The ASCII input.</param>
    /// <param name="expected">The published hash.</param>
    [Theory]
    [InlineData("a", 0xE40C292Cu)]
    [InlineData("b", 0xE70C2DE5u)]
    [InlineData("c", 0xE60C2C52u)]
    [InlineData("foo", 0xA9F37ED7u)]
    [InlineData("foob", 0x3F5076EFu)]
    [InlineData("fooba", 0x39AAA18Au)]
    [InlineData("foobar", 0xBF9CF968u)]
    [InlineData("chongo was here!\n", 0xD49930D5u)]
    public void HashMatchesPublishedVectors(string input, uint expected)
    {
        Assert.Equal(expected, Fnv1a32.Hash(Encoding.ASCII.GetBytes(input)));
    }

    /// <summary>
    /// The specification's partition key hashes to the specification's value.
    /// </summary>
    [Fact]
    public void HashMatchesSpecTestVector()
    {
        Assert.Equal(0xCFEFF006u, Fnv1a32.Hash("org-01/sales/order/order-12345"u8));
    }

    /// <summary>
    /// The specification's partition key maps to partition 6 of 32.
    /// </summary>
    [Fact]
    public void PartitionMatchesSpecTestVector()
    {
        Assert.Equal(6, Fnv1a32.Partition("org-01/sales/order/order-12345", 32));
    }

    /// <summary>
    /// The empty key hashes to the offset basis, so it maps to <c>0x811C9DC5 mod 32 = 5</c>.
    /// </summary>
    [Fact]
    public void PartitionOfEmptyKeyUsesOffsetBasis()
    {
        Assert.Equal(5, Fnv1a32.Partition(string.Empty, 32));
    }

    /// <summary>
    /// Partition is the published hash modulo the partition count.
    /// </summary>
    /// <param name="key">The partition key.</param>
    /// <param name="expected">The expected partition at N=32.</param>
    [Theory]
    [InlineData("a", 12)]
    [InlineData("foobar", 8)]
    public void PartitionIsHashModuloCount(string key, int expected)
    {
        Assert.Equal(expected, Fnv1a32.Partition(key, 32));
    }

    /// <summary>
    /// Non-ASCII keys are hashed as UTF-8, not as UTF-16 or Latin-1.
    /// </summary>
    /// <param name="key">The non-ASCII partition key.</param>
    /// <param name="expectedHash">The FNV-1a-32 hash of the key's UTF-8 bytes.</param>
    /// <param name="expectedPartition">The expected partition at N=32.</param>
    [Theory]
    [InlineData("Zürich", 0xD7007F20u, 0)]
    [InlineData("日本", 0x9F26EE51u, 17)]
    public void PartitionHashesNonAsciiKeysAsUtf8(string key, uint expectedHash, int expectedPartition)
    {
        Assert.Equal(expectedHash, Fnv1a32.Hash(Encoding.UTF8.GetBytes(key)));
        Assert.Equal(expectedPartition, Fnv1a32.Partition(key, 32));
    }

    /// <summary>
    /// A surrogate pair is hashed as one four-byte UTF-8 sequence, the same as JavaScript's <c>TextEncoder</c>.
    /// </summary>
    [Fact]
    public void PartitionHashesSurrogatePairAsOneCodePoint()
    {
        Assert.Equal(0xB8F2D250u, Fnv1a32.Hash([0xF0, 0x9F, 0x98, 0x80, 0x78]));
        Assert.Equal(16, Fnv1a32.Partition("😀x", 32));
    }

    /// <summary>
    /// A lone surrogate is hashed as U+FFFD (<c>EF BF BD</c>), the same as JavaScript's <c>TextEncoder</c>.
    /// </summary>
    /// <remarks>
    /// The keys are literals in the method body, not <c>[InlineData]</c> arguments: attribute strings are stored
    /// as UTF-8 in metadata, so a lone surrogate would not survive.
    /// </remarks>
    [Fact]
    public void PartitionHashesLoneSurrogateAsReplacementCharacter()
    {
        Assert.Equal(0x763177EDu, Fnv1a32.Hash([0x61, 0xEF, 0xBF, 0xBD, 0x62]));
        Assert.Equal(13, Fnv1a32.Partition("a\uD800b", 32));

        Assert.Equal(0x03479C4Au, Fnv1a32.Hash([0xEF, 0xBF, 0xBD]));
        Assert.Equal(10, Fnv1a32.Partition("\uDC00", 32));
    }

    /// <summary>
    /// The UTF-8 hash differs from the Latin-1 hash of the same text, so the encoding matters.
    /// </summary>
    [Fact]
    public void PartitionDoesNotUseLatin1()
    {
        Assert.Equal(0xD7007F20u, Fnv1a32.Hash([0x5A, 0xC3, 0xBC, 0x72, 0x69, 0x63, 0x68]));
        Assert.Equal(0xDC81153Du, Fnv1a32.Hash(Encoding.Latin1.GetBytes("Zürich")));
    }

    /// <summary>
    /// A partition count below one is rejected.
    /// </summary>
    /// <param name="partitionCount">The invalid partition count.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(int.MinValue)]
    public void PartitionRejectsCountBelowOne(int partitionCount)
    {
        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => Fnv1a32.Partition("key", partitionCount));
        Assert.Equal("partitionCount", exception.ParamName);
    }

    /// <summary>
    /// A null key is rejected.
    /// </summary>
    [Fact]
    public void PartitionRejectsNullKey()
    {
        var exception = Assert.Throws<ArgumentNullException>(() => Fnv1a32.Partition(null!, 32));
        Assert.Equal("partitionKey", exception.ParamName);
    }

    /// <summary>
    /// The partition is always in <c>[0, partitionCount)</c>, including hashes with the top bit set.
    /// </summary>
    /// <param name="partitionCount">The partition count.</param>
    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(32)]
    [InlineData(1024)]
    [InlineData(int.MaxValue)]
    public void PartitionIsWithinRange(int partitionCount)
    {
        string[] keys = [string.Empty, "a", "foobar", "org-01/sales/order/order-12345", "Zürich", "日本"];
        foreach (var key in keys)
        {
            var expected = (int)(Fnv1a32.Hash(Encoding.UTF8.GetBytes(key)) % (uint)partitionCount);
            var partition = Fnv1a32.Partition(key, partitionCount);
            Assert.Equal(expected, partition);
            Assert.InRange(partition, 0, partitionCount - 1);
        }
    }

    /// <summary>
    /// Keys on both sides of the stack buffer size give the same result as hashing their UTF-8 bytes.
    /// </summary>
    /// <param name="length">The number of characters in the key.</param>
    /// <param name="nonAscii">Whether every third character is a two-byte UTF-8 character.</param>
    /// <param name="expectedByteCount">The UTF-8 byte count of the key.</param>
    [Theory]
    [InlineData(255, false, 255)]
    [InlineData(256, false, 256)]
    [InlineData(257, false, 257)]
    [InlineData(192, true, 256)]
    [InlineData(193, true, 258)]
    [InlineData(10_000, true, 13_334)]
    public void PartitionOfLongKeyMatchesHash(int length, bool nonAscii, int expectedByteCount)
    {
        var key = string.Create(length, nonAscii, static (span, nonAscii) =>
        {
            for (var i = 0; i < span.Length; i++)
            {
                span[i] = nonAscii && i % 3 == 0 ? 'ü' : (char)('a' + (i % 26));
            }
        });
        Assert.Equal(expectedByteCount, Encoding.UTF8.GetByteCount(key));
        var expected = (int)(Fnv1a32.Hash(Encoding.UTF8.GetBytes(key)) % 32u);
        Assert.Equal(expected, Fnv1a32.Partition(key, 32));
    }
}
