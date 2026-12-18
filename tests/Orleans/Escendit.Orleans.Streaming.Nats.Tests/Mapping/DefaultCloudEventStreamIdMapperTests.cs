// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Mapping;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Mapping;
using global::Orleans.Runtime;
using Xunit;

/// <summary>
/// Tests for <see cref="DefaultCloudEventStreamIdMapper"/>.
/// </summary>
public class DefaultCloudEventStreamIdMapperTests
{
    private const string ExampleType = "com.escendit.sales.order.placed.v1";
    private const string ExampleOrganization = "org-01";
    private const string ExampleSubject = "order-12345";

    /// <summary>
    /// Gets tokens that are not valid subject tokens. Empty values and control characters such as tab are already
    /// refused by the CloudEvents SDK when the attribute is set, so only the tokens it accepts are used here.
    /// </summary>
    /// <returns>The tokens.</returns>
    public static TheoryData<string> InvalidTokens() =>
    [
        "org.01",
        "org 01",
        "org 01",
        "org*",
        "*",
        "org>",
        ">",
        "org​01",
    ];

    /// <summary>
    /// The specification's example event maps to the namespace <c>sales.order.placed.v1</c> and the key
    /// <c>org-01/order-12345</c>.
    /// </summary>
    [Fact]
    public void MapsSpecExampleToNamespaceAndKey()
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        var streamId = mapper.GetStreamId(CreateEvent());

        Assert.Equal("sales.order.placed.v1", streamId.GetNamespace());
        Assert.Equal("org-01/order-12345", streamId.GetKeyAsString());
    }

    /// <summary>
    /// The default type prefix is the platform convention.
    /// </summary>
    [Fact]
    public void DefaultTypePrefixIsConvention()
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        Assert.Equal("com.escendit.", mapper.TypePrefix);
    }

    /// <summary>
    /// A custom mapper replaces the default through the interface.
    /// </summary>
    [Fact]
    public void CustomMapperReplacesDefaultThroughInterface()
    {
        ICloudEventStreamIdMapper mapper = new TenantStreamIdMapper();

        var streamId = mapper.GetStreamId(CreateEvent());

        Assert.Equal(StreamId.Create("tenant", ExampleOrganization), streamId);
    }

    /// <summary>
    /// Two event types of one aggregate map to two streams with the same key.
    /// </summary>
    [Fact]
    public void EventTypesOfOneAggregateMapToDifferentStreams()
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        var placed = mapper.GetStreamId(CreateEvent(type: "com.escendit.sales.order.placed.v1"));
        var paid = mapper.GetStreamId(CreateEvent(type: "com.escendit.sales.order.paid.v1"));

        Assert.NotEqual(placed, paid);
        Assert.Equal("sales.order.paid.v1", paid.GetNamespace());
        Assert.Equal(placed.GetKeyAsString(), paid.GetKeyAsString());
    }

    /// <summary>
    /// A custom type prefix is removed from the namespace.
    /// </summary>
    [Fact]
    public void HonoursCustomTypePrefix()
    {
        var mapper = new DefaultCloudEventStreamIdMapper("org.example.");

        var streamId = mapper.GetStreamId(CreateEvent(type: "org.example.sales.order.placed.v1"));

        Assert.Equal("sales.order.placed.v1", streamId.GetNamespace());
    }

    /// <summary>
    /// A type that doesn't start with the type prefix or isn't <c>{domain}.{entity}.{event}.v{major}</c> is rejected.
    /// </summary>
    /// <param name="type">The type.</param>
    [Theory]
    [InlineData("sales.order.placed.v1")]
    [InlineData("org.example.sales.order.placed.v1")]
    [InlineData("com.escendit.sales.order.placed")]
    [InlineData("com.escendit.sales.order.placed.v01")]
    [InlineData("com.escendit.sales.order.placed.v1.extra")]
    [InlineData("com.escendit.sales.order.>.v1")]
    public void RejectsInvalidType(string type)
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        var exception = Assert.Throws<ArgumentException>(() => mapper.GetStreamId(CreateEvent(type: type)));

        Assert.Equal("cloudEvent", exception.ParamName);
    }

    /// <summary>
    /// A missing <c>type</c>, <c>organization</c>, or <c>subject</c> is rejected, naming the attribute.
    /// </summary>
    /// <param name="attribute">The attribute that is missing.</param>
    [Theory]
    [InlineData("type")]
    [InlineData("organization")]
    [InlineData("subject")]
    public void RejectsMissingAttribute(string attribute)
    {
        var mapper = new DefaultCloudEventStreamIdMapper();
        var cloudEvent = CreateEvent();
        cloudEvent[attribute] = null;

        var exception = Assert.Throws<ArgumentException>(() => mapper.GetStreamId(cloudEvent));

        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains($"'{attribute}'", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// An <c>organization</c> that isn't a string is rejected.
    /// </summary>
    [Fact]
    public void RejectsNonStringOrganization()
    {
        var mapper = new DefaultCloudEventStreamIdMapper();
        var organization = CloudEventAttribute.CreateExtension(
            CloudEventAttributes.Organization,
            CloudEventAttributeType.Integer);
        var cloudEvent = CreateEvent(organization: null, extensionAttributes: organization);
        cloudEvent[organization] = 1;

        var exception = Assert.Throws<ArgumentException>(() => mapper.GetStreamId(cloudEvent));

        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains("must be a string", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// An organization containing <c>/</c> is rejected: the key couldn't be split back into organization and
    /// aggregate ID.
    /// </summary>
    [Fact]
    public void RejectsOrganizationContainingSlash()
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        var exception = Assert.Throws<ArgumentException>(
            () => mapper.GetStreamId(CreateEvent(organization: "org/01")));

        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains("'/'", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// An aggregate ID containing <c>/</c> is kept as it is: the key splits at the first <c>/</c>.
    /// </summary>
    [Fact]
    public void AllowsSlashInAggregateId()
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        var streamId = mapper.GetStreamId(CreateEvent(subject: "order/12345"));

        Assert.Equal("org-01/order/12345", streamId.GetKeyAsString());
    }

    /// <summary>
    /// A type whose event type contains <c>/</c> is rejected: Orleans writes a <see cref="StreamId"/> as
    /// <c>{namespace}/{key}</c> and parses it back at the first <c>/</c>, so the namespace must not contain one.
    /// </summary>
    /// <param name="type">The CloudEvent type.</param>
    [Theory]
    [InlineData("com.escendit.sa/les.order.placed.v1")]
    [InlineData("com.escendit.sales.or/der.placed.v1")]
    [InlineData("com.escendit.sales.order.pla/ced.v1")]
    public void RejectsEventTypeContainingSlash(string type)
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        var exception = Assert.Throws<ArgumentException>(() => mapper.GetStreamId(CreateEvent(type: type)));

        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains("'/'", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// An organization that isn't a valid subject token is rejected.
    /// </summary>
    /// <param name="organization">The organization.</param>
    [Theory]
    [MemberData(nameof(InvalidTokens))]
    public void RejectsInvalidOrganization(string organization)
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        var exception = Assert.Throws<ArgumentException>(
            () => mapper.GetStreamId(CreateEvent(organization: organization)));

        Assert.Equal("cloudEvent", exception.ParamName);
    }

    /// <summary>
    /// A subject (aggregate ID) that isn't a valid subject token is rejected.
    /// </summary>
    /// <param name="subject">The subject.</param>
    [Theory]
    [MemberData(nameof(InvalidTokens))]
    public void RejectsInvalidSubject(string subject)
    {
        var mapper = new DefaultCloudEventStreamIdMapper();
        var cloudEvent = CreateEvent();
        cloudEvent[cloudEvent.SpecVersion.SubjectAttribute] = subject;

        var exception = Assert.Throws<ArgumentException>(() => mapper.GetStreamId(cloudEvent));

        Assert.Equal("cloudEvent", exception.ParamName);
    }

    /// <summary>
    /// A <see langword="null"/> CloudEvent is rejected.
    /// </summary>
    [Fact]
    public void RejectsNullCloudEvent()
    {
        var mapper = new DefaultCloudEventStreamIdMapper();

        var exception = Assert.Throws<ArgumentNullException>(() => mapper.GetStreamId(null!));

        Assert.Equal("cloudEvent", exception.ParamName);
    }

    /// <summary>
    /// An invalid type prefix is rejected.
    /// </summary>
    /// <param name="typePrefix">The type prefix.</param>
    [Theory]
    [InlineData("")]
    [InlineData("com.escendit")]
    [InlineData("com..escendit.")]
    [InlineData("com.esc*ndit.")]
    public void RejectsInvalidTypePrefix(string typePrefix)
    {
        var exception = Assert.Throws<ArgumentException>(() => new DefaultCloudEventStreamIdMapper(typePrefix));

        Assert.Equal("typePrefix", exception.ParamName);
    }

    /// <summary>
    /// A <see langword="null"/> type prefix is rejected.
    /// </summary>
    [Fact]
    public void RejectsNullTypePrefix()
    {
        var exception = Assert.Throws<ArgumentNullException>(() => new DefaultCloudEventStreamIdMapper(null!));

        Assert.Equal("typePrefix", exception.ParamName);
    }

    private static CloudEvent CreateEvent(
        string type = ExampleType,
        string? organization = ExampleOrganization,
        string subject = ExampleSubject,
        params CloudEventAttribute[] extensionAttributes)
    {
        var cloudEvent = new CloudEvent(extensionAttributes)
        {
            Id = "0b8a2a8e-5d5f-4b44-9d2d-6f0c1b6c2f6e",
            Source = new Uri("urn:escendit:sales", UriKind.Absolute),
            Type = type,
            Subject = subject,
        };
        if (organization is not null)
        {
            cloudEvent[CloudEventAttributes.Organization] = organization;
        }

        return cloudEvent;
    }

    /// <summary>
    /// A custom mapper: one stream per organization.
    /// </summary>
    private sealed class TenantStreamIdMapper : ICloudEventStreamIdMapper
    {
        /// <inheritdoc />
        public StreamId GetStreamId(CloudEvent cloudEvent) =>
            StreamId.Create("tenant", (string)cloudEvent[CloudEventAttributes.Organization]!);
    }
}
