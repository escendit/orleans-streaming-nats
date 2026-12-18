// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using System.Text;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsName"/>.
/// </summary>
public class NatsNameTests
{
    /// <summary>
    /// Gets names that are not valid NATS stream or consumer names, with a fragment of the expected reason.
    /// </summary>
    /// <returns>The names and reasons.</returns>
    public static TheoryData<string, string> InvalidNames() => new()
    {
        { string.Empty, "is empty" },
        { "a.b", "contains '.'" },
        { "a*", "contains '*'" },
        { "a>", "contains '>'" },
        { "a/b", "contains '/'" },
        { "a\\b", "contains '\\'" },
        { "a b", "contains whitespace (U+0020)" },
        { "a\u0001b", "contains a control character (U+0001)" },
        { "a\u007Fb", "contains a control character (U+007F)" },
        { "a​b", "contains an invisible character (U+200B)" },
    };

    /// <summary>
    /// Names without separators, wildcards, path separators, whitespace, or invisible characters are valid.
    /// </summary>
    /// <param name="name">The name.</param>
    [Theory]
    [InlineData("EVENTS")]
    [InlineData("EVENTS_DLQ")]
    [InlineData("domain-server-6")]
    [InlineData("6")]
    public void ValidNameHasNoViolation(string name)
    {
        Assert.Null(NatsName.GetViolation(name));
    }

    /// <summary>
    /// Empty names and names with <c>.</c>, <c>*</c>, <c>&gt;</c>, <c>/</c>, <c>\</c>, whitespace, control
    /// characters, or invisible characters have a violation that names the problem.
    /// </summary>
    /// <param name="name">The name.</param>
    /// <param name="expected">A fragment of the expected reason.</param>
    [Theory]
    [MemberData(nameof(InvalidNames))]
    public void InvalidNameHasViolation(string name, string expected)
    {
        var violation = NatsName.GetViolation(name);

        Assert.NotNull(violation);
        Assert.Contains(expected, violation, StringComparison.Ordinal);
    }

    /// <summary>
    /// A name of exactly <see cref="NatsName.MaxLength"/> ASCII characters is valid.
    /// </summary>
    [Fact]
    public void NameOfMaxLengthIsValid()
    {
        var name = new string('a', NatsName.MaxLength);

        Assert.Null(NatsName.GetViolation(name));
    }

    /// <summary>
    /// A name of one ASCII character more than <see cref="NatsName.MaxLength"/> is invalid.
    /// </summary>
    [Fact]
    public void NameLongerThanMaxLengthIsInvalid()
    {
        var name = new string('a', NatsName.MaxLength + 1);

        Assert.Equal("is longer than 255 UTF-8 bytes", NatsName.GetViolation(name));
    }

    /// <summary>
    /// The limit counts UTF-8 bytes, not characters: a name of fewer than 255 characters but more than 255 UTF-8
    /// bytes is invalid.
    /// </summary>
    [Fact]
    public void NameLongerThanMaxLengthInUtf8BytesIsInvalid()
    {
        var name = new string('ä', 128);

        Assert.True(name.Length <= NatsName.MaxLength);
        Assert.True(Encoding.UTF8.GetByteCount(name) > NatsName.MaxLength);
        Assert.Equal("is longer than 255 UTF-8 bytes", NatsName.GetViolation(name));
    }
}
