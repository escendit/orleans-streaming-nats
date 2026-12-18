// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.CloudEvents;

using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsCloudEventDecodeFailure"/>.
/// </summary>
public class NatsCloudEventDecodeFailureTests
{
    /// <summary>
    /// Gets every failure kind (by name, plus a value outside the enum) with a header or attribute name, and its
    /// description.
    /// </summary>
    /// <returns>The kinds, names, and descriptions.</returns>
    public static TheoryData<string, string?, string> Descriptions() => new()
    {
        { nameof(NatsCloudEventDecodeFailureKind.UnknownContentMode), null, "it is in neither binary nor structured mode" },
        { nameof(NatsCloudEventDecodeFailureKind.UnsupportedContentType), "Content-Type", "the content type in 'Content-Type' isn't supported" },
        { nameof(NatsCloudEventDecodeFailureKind.MissingSpecVersion), "ce-specversion", "header 'ce-specversion' is missing" },
        { nameof(NatsCloudEventDecodeFailureKind.UnsupportedSpecVersion), "specversion", "the 'specversion' isn't supported" },
        { nameof(NatsCloudEventDecodeFailureKind.DuplicateHeader), "ce-id", "header 'ce-id' has more than one value" },
        { nameof(NatsCloudEventDecodeFailureKind.MalformedHeaderValue), "ce-time", "the value of header 'ce-time' is malformed" },
        { nameof(NatsCloudEventDecodeFailureKind.InvalidAttribute), "time", "attribute 'time' is invalid" },
        { nameof(NatsCloudEventDecodeFailureKind.MissingRequiredAttribute), "source", "attribute 'source' is missing" },
        { nameof(NatsCloudEventDecodeFailureKind.MalformedPayload), null, "the payload is malformed" },
        { "2147483647", null, "it is invalid" },
    };

    /// <summary>
    /// Each failure kind has its own description, which names the header or attribute.
    /// </summary>
    /// <param name="kind">The name or number of the failure kind.</param>
    /// <param name="name">The header or attribute name.</param>
    /// <param name="description">The expected description, without the common prefix.</param>
    [Theory]
    [MemberData(nameof(Descriptions))]
    public void DescriptionNamesTheHeaderOrAttribute(string kind, string? name, string description)
    {
        // Arrange
        var failure = new NatsCloudEventDecodeFailure(Enum.Parse<NatsCloudEventDecodeFailureKind>(kind), name);

        // Act
        var text = failure.ToString();

        // Assert
        Assert.Equal($"NATS message isn't a valid CloudEvent: {description}.", text);
    }
}
