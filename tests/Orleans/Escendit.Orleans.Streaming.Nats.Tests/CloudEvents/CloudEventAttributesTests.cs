// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.CloudEvents;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Xunit;

/// <summary>
/// Tests for <see cref="CloudEventAttributes"/>.
/// </summary>
public class CloudEventAttributesTests
{
    /// <summary>
    /// Gets every extension attribute the provider knows, with the type its value has.
    /// </summary>
    /// <returns>The attribute names and type names.</returns>
    public static TheoryData<string, string> KnownExtensionTypes() => new()
    {
        { "partitionkey", CloudEventAttributeType.String.Name },
        { "organization", CloudEventAttributeType.String.Name },
        { "traceparent", CloudEventAttributeType.String.Name },
        { "tracestate", CloudEventAttributeType.String.Name },
        { "correlationid", CloudEventAttributeType.String.Name },
        { "causationid", CloudEventAttributeType.String.Name },
        { "authtype", CloudEventAttributeType.String.Name },
        { "authid", CloudEventAttributeType.String.Name },
        { "dataref", CloudEventAttributeType.UriReference.Name },
    };

    /// <summary>
    /// Every known extension is an extension attribute with the name and type the provider expects.
    /// </summary>
    /// <param name="name">The attribute name.</param>
    /// <param name="typeName">The name of the attribute type.</param>
    [Theory]
    [MemberData(nameof(KnownExtensionTypes))]
    public void KnownExtensionHasExpectedType(string name, string typeName)
    {
        // Act
        var attribute = Assert.Single(CloudEventAttributes.KnownExtensions, a => a.Name == name);

        // Assert
        Assert.True(attribute.IsExtension);
        Assert.Equal(typeName, attribute.Type.Name);
    }

    /// <summary>
    /// The provider knows exactly the documented extensions, and no others.
    /// </summary>
    [Fact]
    public void KnownExtensionsAreExactlyTheDocumentedOnes()
    {
        // Arrange
        var expected = KnownExtensionTypes().Select(row => row.Data.Item1).Order(StringComparer.Ordinal);

        // Act
        var actual = CloudEventAttributes.KnownExtensions.Select(a => a.Name).Order(StringComparer.Ordinal);

        // Assert
        Assert.Equal(expected, actual);
    }

    /// <summary>
    /// The partition key extension is the CloudEvents SDK's own <c>partitionkey</c> attribute, so events built with
    /// the SDK's partitioning extension use the same attribute.
    /// </summary>
    [Fact]
    public void PartitionKeyIsTheSdkPartitioningAttribute()
    {
        // Act
        var attribute = Assert.Single(CloudEventAttributes.KnownExtensions, a => a.Name == CloudEventAttributes.PartitionKey);

        // Assert
        Assert.Same(CloudNative.CloudEvents.Extensions.Partitioning.PartitionKeyAttribute, attribute);
    }

    /// <summary>
    /// A required string attribute that is set is returned.
    /// </summary>
    [Fact]
    public void GetRequiredStringReturnsValue()
    {
        // Arrange
        var cloudEvent = new CloudEvent { Subject = "order-12345" };

        // Act
        var value = CloudEventAttributes.GetRequiredString(cloudEvent, "subject");

        // Assert
        Assert.Equal("order-12345", value);
    }

    /// <summary>
    /// A required string attribute that is missing is rejected, naming the attribute.
    /// </summary>
    [Fact]
    public void GetRequiredStringRejectsMissingAttribute()
    {
        // Arrange
        var cloudEvent = new CloudEvent();

        // Act
        var exception = Assert.Throws<ArgumentException>(
            () => CloudEventAttributes.GetRequiredString(cloudEvent, CloudEventAttributes.Organization));

        // Assert
        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains("'organization' is required", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A required string attribute whose value isn't a string is rejected, naming the attribute.
    /// </summary>
    [Fact]
    public void GetRequiredStringRejectsNonStringAttribute()
    {
        // Arrange
        var organization = CloudEventAttribute.CreateExtension(
            CloudEventAttributes.Organization,
            CloudEventAttributeType.Integer);
        var cloudEvent = new CloudEvent([organization]);
        cloudEvent[organization] = 1;

        // Act
        var exception = Assert.Throws<ArgumentException>(
            () => CloudEventAttributes.GetRequiredString(cloudEvent, CloudEventAttributes.Organization));

        // Assert
        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains("'organization' must be a string", exception.Message, StringComparison.Ordinal);
    }
}
