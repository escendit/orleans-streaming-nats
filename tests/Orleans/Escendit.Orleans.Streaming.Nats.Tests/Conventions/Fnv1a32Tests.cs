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
}
