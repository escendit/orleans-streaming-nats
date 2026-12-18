// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsSubjectBuilder"/>.
/// </summary>
public class NatsSubjectBuilderTests
{
    private const string ExampleType = "com.escendit.sales.order.placed.v1";
    private const string ExampleOrganization = "org-01";
    private const string ExampleSubject = "order-12345";
    private const string ExamplePartitionKey = "org-01/sales/order/order-12345";
    private const string ExampleNatsSubject = "events.6.org-01.sales.order.placed.v1.order-12345";

    /// <summary>
    /// Gets tokens that are not valid subject tokens.
    /// </summary>
    /// <returns>The tokens.</returns>
    public static TheoryData<string> InvalidTokens() =>
    [
        string.Empty,
        "org.01",
        "org 01",
        "org\t01",
        "org*",
        "*",
        "org>",
        ">",
    ];

    /// <summary>
    /// The defaults are the platform conventions.
    /// </summary>
    [Fact]
    public void DefaultsMatchConventions()
    {
        var builder = new NatsSubjectBuilder();

        Assert.Equal("events", builder.SubjectPrefix);
        Assert.Equal(32, builder.PartitionCount);
        Assert.Equal("com.escendit.", builder.TypePrefix);
    }

    /// <summary>
    /// The specification's example event maps to the specification's subject.
    /// </summary>
    [Fact]
    public void BuildsSpecExampleFromCloudEvent()
    {
        var builder = new NatsSubjectBuilder();

        Assert.Equal(ExampleNatsSubject, builder.Build(CreateExampleEvent()));
    }

    /// <summary>
    /// The primitive overload builds the same subject as the CloudEvent overload.
    /// </summary>
    [Fact]
    public void BuildsSpecExampleFromValues()
    {
        var builder = new NatsSubjectBuilder();

        Assert.Equal(
            ExampleNatsSubject,
            builder.Build(ExampleType, ExampleOrganization, ExampleSubject, ExamplePartitionKey));
    }

    /// <summary>
    /// The subject starts with a custom subject prefix, including a multi-token prefix.
    /// </summary>
    /// <param name="subjectPrefix">The subject prefix.</param>
    /// <param name="expected">The expected subject.</param>
    [Theory]
    [InlineData("custom", "custom.6.org-01.sales.order.placed.v1.order-12345")]
    [InlineData("dlq.events", "dlq.events.6.org-01.sales.order.placed.v1.order-12345")]
    public void UsesCustomSubjectPrefix(string subjectPrefix, string expected)
    {
        var builder = new NatsSubjectBuilder(subjectPrefix: subjectPrefix);

        Assert.Equal(expected, builder.Build(CreateExampleEvent()));
    }

    /// <summary>
    /// The partition is <c>0xCFEFF006</c> modulo a custom partition count. The expected values are computed by hand.
    /// </summary>
    /// <param name="partitionCount">The partition count.</param>
    /// <param name="expectedPartition">The expected partition.</param>
    [Theory]
    [InlineData(1, 0)]
    [InlineData(11, 7)]
    [InlineData(13, 9)]
    [InlineData(16, 6)]
    [InlineData(100, 62)]
    public void UsesCustomPartitionCount(int partitionCount, int expectedPartition)
    {
        var builder = new NatsSubjectBuilder(partitionCount: partitionCount);

        Assert.Equal(
            $"events.{expectedPartition}.org-01.sales.order.placed.v1.order-12345",
            builder.Build(CreateExampleEvent()));
    }

    /// <summary>
    /// A custom type prefix is removed from the type.
    /// </summary>
    [Fact]
    public void UsesCustomTypePrefix()
    {
        var builder = new NatsSubjectBuilder(typePrefix: "org.example.");

        Assert.Equal(
            ExampleNatsSubject,
            builder.Build("org.example.sales.order.placed.v1", ExampleOrganization, ExampleSubject, ExamplePartitionKey));
    }

    /// <summary>
    /// The major version may have several digits.
    /// </summary>
    [Fact]
    public void AcceptsMultiDigitMajorVersion()
    {
        var builder = new NatsSubjectBuilder();

        Assert.Equal(
            "events.6.org-01.sales.order.placed.v12.order-12345",
            builder.Build("com.escendit.sales.order.placed.v12", ExampleOrganization, ExampleSubject, ExamplePartitionKey));
    }

    /// <summary>
    /// Major version 0 is a valid number.
    /// </summary>
    [Fact]
    public void AcceptsMajorVersionZero()
    {
        var builder = new NatsSubjectBuilder();

        Assert.Equal(
            "events.6.org-01.sales.order.placed.v0.order-12345",
            builder.Build("com.escendit.sales.order.placed.v0", ExampleOrganization, ExampleSubject, ExamplePartitionKey));
    }

    /// <summary>
    /// An invalid organization token is rejected.
    /// </summary>
    /// <param name="organization">The organization.</param>
    [Theory]
    [MemberData(nameof(InvalidTokens))]
    public void RejectsInvalidOrganization(string organization)
    {
        var builder = new NatsSubjectBuilder();

        var exception = Assert.Throws<ArgumentException>(
            () => builder.Build(ExampleType, organization, ExampleSubject, ExamplePartitionKey));
        Assert.Equal("organization", exception.ParamName);
    }

    /// <summary>
    /// An invalid subject token is rejected.
    /// </summary>
    /// <param name="subject">The subject.</param>
    [Theory]
    [MemberData(nameof(InvalidTokens))]
    public void RejectsInvalidSubject(string subject)
    {
        var builder = new NatsSubjectBuilder();

        var exception = Assert.Throws<ArgumentException>(
            () => builder.Build(ExampleType, ExampleOrganization, subject, ExamplePartitionKey));
        Assert.Equal("subject", exception.ParamName);
    }

    /// <summary>
    /// An invalid CloudEvent <c>subject</c> or <c>organization</c> is rejected by the CloudEvent overload.
    /// Empty values and control characters such as tab are already refused by the CloudEvents SDK when the
    /// attribute is set, so only the tokens it accepts are used here.
    /// </summary>
    /// <param name="token">The invalid token.</param>
    [Theory]
    [InlineData("org.01")]
    [InlineData("org 01")]
    [InlineData("org\u00A001")]
    [InlineData("org*")]
    [InlineData("*")]
    [InlineData("org>")]
    [InlineData(">")]
    public void RejectsInvalidCloudEventTokens(string token)
    {
        var builder = new NatsSubjectBuilder();

        var withSubject = CreateExampleEvent();
        withSubject.Subject = token;
        Assert.Equal("subject", Assert.Throws<ArgumentException>(() => builder.Build(withSubject)).ParamName);

        var withOrganization = CreateExampleEvent();
        withOrganization[CloudEventAttributes.Organization] = token;
        Assert.Equal("organization", Assert.Throws<ArgumentException>(() => builder.Build(withOrganization)).ParamName);
    }

    /// <summary>
    /// An invalid CloudEvent <c>type</c> is rejected by the CloudEvent overload.
    /// </summary>
    /// <param name="type">The invalid type.</param>
    [Theory]
    [InlineData("sales.order.placed.v1")]
    [InlineData("com.escendit.sales.order.placed")]
    [InlineData("com.escendit.sales.order.placed.v1.extra")]
    [InlineData("com.escendit.sales.order.>.v1")]
    public void RejectsInvalidCloudEventType(string type)
    {
        var builder = new NatsSubjectBuilder();
        var cloudEvent = CreateExampleEvent();
        cloudEvent.Type = type;

        Assert.Equal("type", Assert.Throws<ArgumentException>(() => builder.Build(cloudEvent)).ParamName);
    }

    /// <summary>
    /// A type without the type prefix, without <c>.v&lt;N&gt;</c>, or with the wrong number of tokens is rejected.
    /// </summary>
    /// <param name="type">The type.</param>
    [Theory]
    [InlineData("")]
    [InlineData("com.escendit.")]
    [InlineData("sales.order.placed.v1")]
    [InlineData("Com.Escendit.sales.order.placed.v1")]
    [InlineData("com.escendit-sales.order.placed.v1")]
    [InlineData("com.escendit.sales.order.placed")]
    [InlineData("com.escendit.sales.order.placed.v")]
    [InlineData("com.escendit.sales.order.placed.vx")]
    [InlineData("com.escendit.sales.order.placed.V1")]
    [InlineData("com.escendit.sales.order.placed.v1a")]
    [InlineData("com.escendit.sales.order.placed.1")]
    [InlineData("com.escendit.sales.order.placed.v-1")]
    [InlineData("com.escendit.sales.order.placed.v01")]
    [InlineData("com.escendit.sales.order.placed.v00")]
    [InlineData("com.escendit.sales.order.placed.v007")]
    [InlineData("com.escendit.sales.order.placed.v١")]
    [InlineData("com.escendit.sales.order.placed.v1.")]
    [InlineData("com.escendit.order.placed.v1")]
    [InlineData("com.escendit.eu.sales.order.placed.v1")]
    [InlineData("com.escendit.sales..placed.v1")]
    [InlineData("com.escendit..sales.order.placed.v1")]
    [InlineData("com.escendit.sales.ord*r.placed.v1")]
    [InlineData("com.escendit.sales.order.>.v1")]
    [InlineData("com.escendit.sales.order.pla ced.v1")]
    [InlineData("com.escendit.sales.order\t.placed.v1")]
    public void RejectsInvalidType(string type)
    {
        var builder = new NatsSubjectBuilder();

        var exception = Assert.Throws<ArgumentException>(
            () => builder.Build(type, ExampleOrganization, ExampleSubject, ExamplePartitionKey));
        Assert.Equal("type", exception.ParamName);
    }

    /// <summary>
    /// <see langword="null"/> arguments throw <see cref="ArgumentNullException"/> naming the argument.
    /// </summary>
    [Fact]
    public void RejectsNullArguments()
    {
        var builder = new NatsSubjectBuilder();

        Assert.Equal(
            "type",
            Assert.Throws<ArgumentNullException>(() => builder.Build(null!, ExampleOrganization, ExampleSubject, ExamplePartitionKey)).ParamName);
        Assert.Equal(
            "organization",
            Assert.Throws<ArgumentNullException>(() => builder.Build(ExampleType, null!, ExampleSubject, ExamplePartitionKey)).ParamName);
        Assert.Equal(
            "subject",
            Assert.Throws<ArgumentNullException>(() => builder.Build(ExampleType, ExampleOrganization, null!, ExamplePartitionKey)).ParamName);
        Assert.Equal(
            "partitionKey",
            Assert.Throws<ArgumentNullException>(() => builder.Build(ExampleType, ExampleOrganization, ExampleSubject, null!)).ParamName);
        Assert.Equal(
            "cloudEvent",
            Assert.Throws<ArgumentNullException>(() => builder.Build((CloudEvent)null!)).ParamName);
    }

    /// <summary>
    /// A CloudEvent without one of the attributes the subject needs is rejected, naming the attribute.
    /// </summary>
    /// <param name="attribute">The missing attribute.</param>
    [Theory]
    [InlineData("type")]
    [InlineData("subject")]
    [InlineData("organization")]
    [InlineData("partitionkey")]
    public void RejectsCloudEventWithoutRequiredAttribute(string attribute)
    {
        var builder = new NatsSubjectBuilder();
        var cloudEvent = CreateExampleEvent();
        cloudEvent[attribute] = null;

        var exception = Assert.Throws<ArgumentException>(() => builder.Build(cloudEvent));
        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains($"'{attribute}'", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A CloudEvent whose <c>partitionkey</c> extension is not a string is rejected.
    /// </summary>
    [Fact]
    public void RejectsNonStringPartitionKey()
    {
        var builder = new NatsSubjectBuilder();
        var partitionKey = CloudEventAttribute.CreateExtension(
            CloudEventAttributes.PartitionKey,
            CloudEventAttributeType.Integer);
        var cloudEvent = CreateExampleEvent(partitionKey);
        cloudEvent[partitionKey] = 42;

        var exception = Assert.Throws<ArgumentException>(() => builder.Build(cloudEvent));
        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains("'partitionkey'", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The partition count must be at least 1.
    /// </summary>
    /// <param name="partitionCount">The partition count.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(int.MinValue)]
    public void RejectsPartitionCountBelowOne(int partitionCount)
    {
        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => new NatsSubjectBuilder(partitionCount: partitionCount));
        Assert.Equal("partitionCount", exception.ParamName);
    }

    /// <summary>
    /// An invalid subject prefix is rejected.
    /// </summary>
    /// <param name="subjectPrefix">The subject prefix.</param>
    [Theory]
    [InlineData("")]
    [InlineData("a b")]
    [InlineData("a.*")]
    [InlineData("a.>")]
    [InlineData("a.")]
    [InlineData(".a")]
    public void RejectsInvalidSubjectPrefix(string subjectPrefix)
    {
        var exception = Assert.Throws<ArgumentException>(() => new NatsSubjectBuilder(subjectPrefix: subjectPrefix));
        Assert.Equal("subjectPrefix", exception.ParamName);
    }

    /// <summary>
    /// A type prefix that is empty, doesn't end in <c>.</c>, or has an invalid token is rejected.
    /// </summary>
    /// <param name="typePrefix">The type prefix.</param>
    [Theory]
    [InlineData("")]
    [InlineData(".")]
    [InlineData("com.escendit")]
    [InlineData("com..x.")]
    [InlineData(".com.")]
    [InlineData("com.esc*ndit.")]
    [InlineData("com. escendit.")]
    public void RejectsInvalidTypePrefix(string typePrefix)
    {
        var exception = Assert.Throws<ArgumentException>(() => new NatsSubjectBuilder(typePrefix: typePrefix));
        Assert.Equal("typePrefix", exception.ParamName);
    }

    /// <summary>
    /// The message for a type prefix with an invalid token names the whole type prefix, including its trailing
    /// <c>.</c>.
    /// </summary>
    [Fact]
    public void InvalidTypePrefixMessageNamesTheTypePrefix()
    {
        var exception = Assert.Throws<ArgumentException>(() => new NatsSubjectBuilder(typePrefix: "com..x."));
        Assert.Contains("'com..x.'", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// <see langword="null"/> prefixes throw <see cref="ArgumentNullException"/>.
    /// </summary>
    [Fact]
    public void RejectsNullPrefixes()
    {
        Assert.Equal(
            "subjectPrefix",
            Assert.Throws<ArgumentNullException>(() => new NatsSubjectBuilder(subjectPrefix: null!)).ParamName);
        Assert.Equal(
            "typePrefix",
            Assert.Throws<ArgumentNullException>(() => new NatsSubjectBuilder(typePrefix: null!)).ParamName);
    }

    private static CloudEvent CreateExampleEvent(params CloudEventAttribute[] extensionAttributes)
    {
        var cloudEvent = new CloudEvent(extensionAttributes)
        {
            Id = "0b8a2a8e-5d5f-4b44-9d2d-6f0c1b6c2f6e",
            Source = new Uri("urn:escendit:sales", UriKind.Absolute),
            Type = ExampleType,
            Subject = ExampleSubject,
        };
        cloudEvent[CloudEventAttributes.Organization] = ExampleOrganization;
        if (extensionAttributes.Length == 0)
        {
            cloudEvent[CloudEventAttributes.PartitionKey] = ExamplePartitionKey;
        }

        return cloudEvent;
    }
}
