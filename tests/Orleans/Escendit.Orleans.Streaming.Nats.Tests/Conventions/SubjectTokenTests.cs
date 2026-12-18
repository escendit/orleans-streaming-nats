// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="SubjectToken"/>.
/// </summary>
public class SubjectTokenTests
{
    /// <summary>
    /// Tokens without separators, wildcards or whitespace are valid, including non-ASCII tokens.
    /// </summary>
    /// <param name="token">The token.</param>
    [Theory]
    [InlineData("org-01")]
    [InlineData("order-12345")]
    [InlineData("sales")]
    [InlineData("v1")]
    [InlineData("ä-ü")]
    [InlineData("a_b")]
    [InlineData("A")]
    public void ValidTokenIsAccepted(string token)
    {
        Assert.True(SubjectToken.IsValid(token));
        SubjectToken.ThrowIfInvalid(token);
    }

    /// <summary>
    /// Empty tokens and tokens with <c>.</c>, whitespace, invisible characters, <c>*</c> or <c>&gt;</c> are rejected.
    /// </summary>
    /// <param name="token">The token.</param>
    [Theory]
    [InlineData("")]
    [InlineData("a.b")]
    [InlineData(".")]
    [InlineData("a b")]
    [InlineData(" ")]
    [InlineData("a\tb")]
    [InlineData("a\nb")]
    [InlineData("a\rb")]
    [InlineData("a\u00A0b")]
    [InlineData("a\u200Bb")]
    [InlineData("a\uFEFFb")]
    [InlineData("a\u202Eb")]
    [InlineData("a\u00ADb")]
    [InlineData("*")]
    [InlineData("a*")]
    [InlineData(">")]
    [InlineData("a>")]
    public void InvalidTokenIsRejected(string token)
    {
        Assert.False(SubjectToken.IsValid(token));
        var exception = Assert.Throws<ArgumentException>(() => SubjectToken.ThrowIfInvalid(token, "organization"));
        Assert.Equal("organization", exception.ParamName);
    }

    /// <summary>
    /// The parameter name defaults to the caller's argument expression.
    /// </summary>
    [Fact]
    public void ParamNameDefaultsToArgumentExpression()
    {
        var subject = "a*";
        var exception = Assert.Throws<ArgumentException>(() => SubjectToken.ThrowIfInvalid(subject));
        Assert.Equal(nameof(subject), exception.ParamName);
    }

    /// <summary>
    /// The message names the offending character.
    /// </summary>
    /// <param name="token">The token.</param>
    /// <param name="expected">A fragment of the expected message.</param>
    [Theory]
    [InlineData("", "is empty")]
    [InlineData("a.b", "contains '.'")]
    [InlineData("a*", "contains '*'")]
    [InlineData("a>", "contains '>'")]
    [InlineData("a\tb", "contains whitespace (U+0009)")]
    [InlineData("a\u200Bb", "contains an invisible character (U+200B)")]
    public void MessageNamesTheViolation(string token, string expected)
    {
        var exception = Assert.Throws<ArgumentException>(() => SubjectToken.ThrowIfInvalid(token, "subject"));
        Assert.Contains(expected, exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A <see langword="null"/> token is invalid, and throws <see cref="ArgumentNullException"/>.
    /// </summary>
    [Fact]
    public void NullTokenIsRejected()
    {
        Assert.False(SubjectToken.IsValid(null));
        var exception = Assert.Throws<ArgumentNullException>(() => SubjectToken.ThrowIfInvalid(null, "token"));
        Assert.Equal("token", exception.ParamName);
    }

    /// <summary>
    /// A dot-separated sequence of valid tokens is a valid subject.
    /// </summary>
    /// <param name="value">The subject.</param>
    [Theory]
    [InlineData("events")]
    [InlineData("dlq.events")]
    [InlineData("a.b.c")]
    public void ValidSubjectIsAccepted(string value)
    {
        var exception = Record.Exception(() => SubjectToken.ThrowIfInvalidSubject(value));
        Assert.Null(exception);
    }

    /// <summary>
    /// A subject with an empty or invalid token is rejected.
    /// </summary>
    /// <param name="value">The subject.</param>
    [Theory]
    [InlineData("")]
    [InlineData(".")]
    [InlineData("a..b")]
    [InlineData(".a")]
    [InlineData("a.")]
    [InlineData("a.*")]
    [InlineData("a.>")]
    [InlineData("a. b")]
    public void InvalidSubjectIsRejected(string value)
    {
        var exception = Assert.Throws<ArgumentException>(() => SubjectToken.ThrowIfInvalidSubject(value, "subjectPrefix"));
        Assert.Equal("subjectPrefix", exception.ParamName);
    }

    /// <summary>
    /// A <see langword="null"/> subject throws <see cref="ArgumentNullException"/>.
    /// </summary>
    [Fact]
    public void NullSubjectIsRejected()
    {
        var exception = Assert.Throws<ArgumentNullException>(() => SubjectToken.ThrowIfInvalidSubject(null, "subjectPrefix"));
        Assert.Equal("subjectPrefix", exception.ParamName);
    }

    /// <summary>
    /// A dot-separated sequence of valid tokens has no subject violation.
    /// </summary>
    /// <param name="value">The subject.</param>
    [Theory]
    [InlineData("events")]
    [InlineData("dlq.events")]
    [InlineData("a.b.c")]
    public void ValidSubjectHasNoViolation(string value)
    {
        Assert.Null(SubjectToken.GetSubjectViolation(value));
    }

    /// <summary>
    /// A subject with an empty or invalid token has the violation of its first invalid token.
    /// </summary>
    /// <param name="value">The subject.</param>
    /// <param name="expected">The expected violation.</param>
    [Theory]
    [InlineData("", "is empty")]
    [InlineData("a..b", "is empty")]
    [InlineData("a.", "is empty")]
    [InlineData("a.*", "contains '*'")]
    [InlineData("a.>.", "contains '>'")]
    [InlineData("a. b", "contains whitespace (U+0020)")]
    public void InvalidSubjectHasViolationOfFirstInvalidToken(string value, string expected)
    {
        Assert.Equal(expected, SubjectToken.GetSubjectViolation(value));
    }
}
