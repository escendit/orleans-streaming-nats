// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.CloudEvents;

using System.Text;
using System.Text.Json;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.SystemTextJson;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsCloudEventFormatter"/>.
/// </summary>
public class NatsCloudEventFormatterTests
{
    private const string Id = "0b6f3c1e-2d4a-4f8e-9c7b-5a1d2e3f4a5b";
    private const string Source = "urn:escendit:sales";
    private const string Type = "com.escendit.sales.order.placed.v1";
    private const string Time = "2026-12-18T10:15:30.123Z";
    private const string DataContentType = "application/json";
    private const string DataSchema = "https://schemas.escendit.com/sales/order-placed/v1.json";
    private const string Subject = "order-12345";
    private const string Data = "{\"orderId\":\"order-12345\",\"total\":42.5}";
    private const string SpecVersionHeader = "ce-specversion";
    private const string ContentTypeHeader = "Content-Type";
    private const string NatsMsgIdHeader = "Nats-Msg-Id";
    private const string StructuredContentType = "application/cloudevents+json; charset=utf-8";

    private static readonly DateTimeOffset FixedTime = new(2026, 12, 18, 10, 15, 30, 123, TimeSpan.Zero);

    private readonly NatsCloudEventFormatter _formatter = new();

    /// <summary>
    /// Gets every extension the issue lists, with a value of the attribute's type.
    /// </summary>
    /// <returns>The attribute names and values.</returns>
    public static TheoryData<string, object> ExtensionValues() => new()
    {
        { CloudEventAttributes.TraceParent, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" },
        { CloudEventAttributes.TraceState, "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7" },
        { CloudEventAttributes.CorrelationId, "req-7f3a" },
        { CloudEventAttributes.CausationId, "cmd-place-order-12345" },
        { CloudEventAttributes.PartitionKey, "org-01/sales/order/order-12345" },
        { CloudEventAttributes.Organization, "org-01" },
        { CloudEventAttributes.AuthType, "app_user" },
        { CloudEventAttributes.AuthId, "user-42" },
        { CloudEventAttributes.DataRef, new Uri("https://blobs.escendit.com/orders/order-12345.json") },
    };

    /// <summary>
    /// Gets <c>Content-Type</c> values of the CloudEvents media type that aren't the JSON event format.
    /// </summary>
    /// <returns>The content types.</returns>
    public static TheoryData<string> UnsupportedStructuredContentTypes() =>
    [
        "application/cloudevents-batch+json",
        "application/cloudevents+avro",
        "application/cloudevents+protobuf",
    ];

    /// <summary>
    /// Gets the attributes every CloudEvent must have, which decoding requires.
    /// </summary>
    /// <returns>The header names and attribute names.</returns>
    public static TheoryData<string> RequiredAttributes() =>
    [
        "id",
        "source",
        "type",
    ];

    /// <summary>
    /// Every core attribute survives a binary-mode round trip.
    /// </summary>
    [Fact]
    public void BinaryRoundTripKeepsAllCoreAttributes()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        var message = _formatter.Encode(cloudEvent);

        // Act
        var result = _formatter.Decode(message.Headers, message.Data);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        var decoded = result.CloudEvent;
        Assert.Equal(CloudEventsSpecVersion.V1_0, decoded.SpecVersion);
        Assert.Equal(Id, decoded.Id);
        Assert.Equal(new Uri(Source, UriKind.RelativeOrAbsolute), decoded.Source);
        Assert.Equal(Type, decoded.Type);
        Assert.Equal(FixedTime, decoded.Time);
        Assert.Equal(DataContentType, decoded.DataContentType);
        Assert.Equal(new Uri(DataSchema), decoded.DataSchema);
        Assert.Equal(Subject, decoded.Subject);
    }

    /// <summary>
    /// Every extension survives a binary-mode round trip, with its type.
    /// </summary>
    /// <param name="name">The extension name.</param>
    /// <param name="value">The extension value.</param>
    [Theory]
    [MemberData(nameof(ExtensionValues))]
    public void BinaryRoundTripKeepsExtensions(string name, object value)
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent[name] = value;
        var message = _formatter.Encode(cloudEvent);

        // Act
        var result = _formatter.Decode(message.Headers, message.Data);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        var actual = result.CloudEvent[name];
        Assert.Equal(value, actual);
        Assert.IsType(value?.GetType() ?? typeof(object), actual);
    }

    /// <summary>
    /// All extensions together survive a binary-mode round trip.
    /// </summary>
    [Fact]
    public void BinaryRoundTripKeepsAllExtensionsTogether()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        foreach (var row in ExtensionValues())
        {
            cloudEvent[row.Data.Item1] = row.Data.Item2;
        }

        var message = _formatter.Encode(cloudEvent);

        // Act
        var result = _formatter.Decode(message.Headers, message.Data);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.All(ExtensionValues(), row => Assert.Equal(row.Data.Item2, result.CloudEvent[row.Data.Item1]));
    }

    /// <summary>
    /// The data survives a binary-mode round trip; JSON data is decoded as a <see cref="JsonElement"/>.
    /// </summary>
    [Fact]
    public void BinaryRoundTripKeepsData()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        var message = _formatter.Encode(cloudEvent);

        // Act
        var result = _formatter.Decode(message.Headers, message.Data);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        var data = Assert.IsType<JsonElement>(result.CloudEvent.Data);
        Assert.Equal(Data, data.GetRawText());
    }

    /// <summary>
    /// An event without data is encoded with an empty body and decoded without data.
    /// </summary>
    [Fact]
    public void BinaryRoundTripWithoutDataHasEmptyBody()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent.Data = null;

        // Act
        var message = _formatter.Encode(cloudEvent);
        var result = _formatter.Decode(message.Headers, message.Data);

        // Assert
        Assert.True(message.Data.IsEmpty);
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Null(result.CloudEvent.Data);
    }

    /// <summary>
    /// The body is the encoded data.
    /// </summary>
    [Fact]
    public void EncodeWritesDataAsBody()
    {
        // Act
        var message = _formatter.Encode(CreateCloudEvent());

        // Assert
        Assert.Equal(Data, Encoding.UTF8.GetString(message.Data.Span));
    }

    /// <summary>
    /// Every attribute, including <c>specversion</c> and the extensions, is a <c>ce-</c> header with the attribute's
    /// canonical string representation.
    /// </summary>
    [Fact]
    public void EncodeWritesEveryAttributeAsCePrefixedHeader()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent[CloudEventAttributes.Organization] = "org-01";
        cloudEvent[CloudEventAttributes.DataRef] = new Uri("https://blobs.escendit.com/orders/order-12345.json");

        // Act
        var message = _formatter.Encode(cloudEvent);

        // Assert
        var expected = new Dictionary<string, string>
        {
            [SpecVersionHeader] = "1.0",
            ["ce-id"] = Id,
            ["ce-source"] = Source,
            ["ce-type"] = Type,
            ["ce-time"] = Time,
            ["ce-datacontenttype"] = DataContentType,
            ["ce-dataschema"] = DataSchema,
            ["ce-subject"] = Subject,
            ["ce-organization"] = "org-01",
            ["ce-dataref"] = "https://blobs.escendit.com/orders/order-12345.json",
        };
        var actual = message.Headers
            .Where(header => header.Key.StartsWith("ce-", StringComparison.Ordinal))
            .ToDictionary(header => header.Key, header => header.Value.ToString());
        Assert.Equal(expected.OrderBy(h => h.Key, StringComparer.Ordinal), actual.OrderBy(h => h.Key, StringComparer.Ordinal));
    }

    /// <summary>
    /// <c>datacontenttype</c> is written both as <c>ce-datacontenttype</c> (the binding) and as <c>Content-Type</c>.
    /// </summary>
    [Fact]
    public void EncodeWritesDataContentTypeAsContentTypeAndCeHeader()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent.DataContentType = "application/json; charset=utf-8";

        // Act
        var message = _formatter.Encode(cloudEvent);

        // Assert
        Assert.Equal("application/json;%20charset=utf-8", message.Headers["ce-datacontenttype"].ToString());
        Assert.Equal("application/json; charset=utf-8", message.Headers[ContentTypeHeader].ToString());
    }

    /// <summary>
    /// An event without <c>datacontenttype</c> gets no <c>Content-Type</c> header.
    /// </summary>
    [Fact]
    public void EncodeWritesNoContentTypeWithoutDataContentType()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent.DataContentType = null;
        cloudEvent.Data = null;

        // Act
        var message = _formatter.Encode(cloudEvent);

        // Assert
        Assert.False(message.Headers.ContainsKey(ContentTypeHeader));
        Assert.False(message.Headers.ContainsKey("ce-datacontenttype"));
    }

    /// <summary>
    /// Non-ASCII attribute values are percent-encoded in their headers.
    /// </summary>
    [Fact]
    public void EncodePercentEncodesNonAsciiHeaderValues()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent.Subject = "Bestellung Zürich €";

        // Act
        var message = _formatter.Encode(cloudEvent);

        // Assert
        Assert.Equal("Bestellung%20Z%C3%BCrich%20%E2%82%AC", message.Headers["ce-subject"].ToString());
    }

    /// <summary>
    /// Non-ASCII attribute values are decoded back to the original value.
    /// </summary>
    [Fact]
    public void NonAsciiHeaderValuesRoundTrip()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent.Subject = "Bestellung Zürich € 😀";
        cloudEvent[CloudEventAttributes.AuthId] = "José \"Pepe\" 100%";
        var message = _formatter.Encode(cloudEvent);

        // Act
        var result = _formatter.Decode(message.Headers, message.Data);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal("Bestellung Zürich € 😀", result.CloudEvent.Subject);
        Assert.Equal("José \"Pepe\" 100%", result.CloudEvent[CloudEventAttributes.AuthId]);
    }

    /// <summary>
    /// <c>Nats-Msg-Id</c>, which JetStream uses to drop duplicates, equals the event's <c>id</c>.
    /// </summary>
    [Fact]
    public void NatsMsgIdEqualsId()
    {
        // Act
        var message = _formatter.Encode(CreateCloudEvent());

        // Assert
        Assert.Equal(Id, message.Headers[NatsMsgIdHeader].ToString());
    }

    /// <summary>
    /// An event that the CloudEvents SDK considers invalid isn't encoded.
    /// </summary>
    [Fact]
    public void EncodeRejectsInvalidCloudEvent()
    {
        // Arrange
        var cloudEvent = new CloudEvent { Source = new Uri(Source, UriKind.RelativeOrAbsolute), Type = Type };

        // Act
        void Act() => _formatter.Encode(cloudEvent);

        // Assert
        Assert.Throws<ArgumentException>("cloudEvent", Act);
    }

    /// <summary>
    /// Header names are matched case-insensitively, as NATS header names are.
    /// </summary>
    [Fact]
    public void DecodeReadsHeaderNamesCaseInsensitively()
    {
        // Arrange
        var headers = new NatsHeaders
        {
            ["CE-SpecVersion"] = "1.0",
            ["Ce-Id"] = Id,
            ["CE-SOURCE"] = Source,
            ["ce-Type"] = Type,
            ["CE-ORGANIZATION"] = "org-01",
        };

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal(Id, result.CloudEvent.Id);
        Assert.Equal(Type, result.CloudEvent.Type);
        Assert.Equal("org-01", result.CloudEvent[CloudEventAttributes.Organization]);
    }

    /// <summary>
    /// Without <c>ce-datacontenttype</c>, <c>datacontenttype</c> comes from <c>Content-Type</c>.
    /// </summary>
    [Fact]
    public void DecodeFallsBackToContentTypeForDataContentType()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers[ContentTypeHeader] = "text/plain; charset=utf-8";

        // Act
        var result = _formatter.Decode(headers, Encoding.UTF8.GetBytes("hello"));

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal("text/plain; charset=utf-8", result.CloudEvent.DataContentType);
        Assert.Equal("hello", result.CloudEvent.Data);
    }

    /// <summary>
    /// <c>ce-datacontenttype</c> wins over <c>Content-Type</c>.
    /// </summary>
    [Fact]
    public void DecodePrefersCeDataContentTypeOverContentType()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers["ce-datacontenttype"] = "text/plain";
        headers[ContentTypeHeader] = "application/octet-stream";

        // Act
        var result = _formatter.Decode(headers, Encoding.UTF8.GetBytes("hello"));

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal("text/plain", result.CloudEvent.DataContentType);
    }

    /// <summary>
    /// Headers that aren't CloudEvent attributes, such as <c>Nats-Msg-Id</c>, don't become attributes.
    /// </summary>
    [Fact]
    public void DecodeIgnoresNonCloudEventHeaders()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers[NatsMsgIdHeader] = Id;
        headers["X-Custom"] = "value";

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.DoesNotContain(result.CloudEvent.ExtensionAttributes, a => result.CloudEvent[a] is not null);
    }

    /// <summary>
    /// An unknown <c>ce-</c> header becomes a string extension.
    /// </summary>
    [Fact]
    public void DecodeKeepsUnknownExtensionsAsStrings()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers["ce-tenantregion"] = "eu%20west";

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal("eu west", result.CloudEvent["tenantregion"]);
    }

    /// <summary>
    /// A structured-mode message in the JSON event format is decoded, with its data and extensions.
    /// </summary>
    [Fact]
    public void StructuredModeDecodesJsonEventFormat()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent[CloudEventAttributes.Organization] = "org-01";
        var (headers, body) = EncodeStructured(cloudEvent);

        // Act
        var result = _formatter.Decode(headers, body);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal(Id, result.CloudEvent.Id);
        Assert.Equal(Type, result.CloudEvent.Type);
        Assert.Equal(FixedTime, result.CloudEvent.Time);
        Assert.Equal(Subject, result.CloudEvent.Subject);
        Assert.Equal("org-01", result.CloudEvent[CloudEventAttributes.Organization]);
        var data = Assert.IsType<JsonElement>(result.CloudEvent.Data);
        Assert.Equal(Data, data.GetRawText());
    }

    /// <summary>
    /// The CloudEvents media type is matched case-insensitively, with or without the <c>+json</c> suffix.
    /// </summary>
    /// <param name="contentType">The <c>Content-Type</c> header value.</param>
    [Theory]
    [InlineData("APPLICATION/CloudEvents+JSON")]
    [InlineData("application/cloudevents+json")]
    [InlineData("application/cloudevents")]
    public void StructuredModeContentTypeIsMatchedCaseInsensitively(string contentType)
    {
        // Arrange
        var (headers, body) = EncodeStructured(CreateCloudEvent());
        headers[ContentTypeHeader] = contentType;

        // Act
        var result = _formatter.Decode(headers, body);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal(Id, result.CloudEvent.Id);
    }

    /// <summary>
    /// Structured-mode decoding gives known extensions their type.
    /// </summary>
    [Fact]
    public void StructuredModeDecodeKeepsKnownExtensionTypes()
    {
        // Arrange
        var dataRef = new Uri("https://blobs.escendit.com/orders/order-12345.json");
        var cloudEvent = CreateCloudEvent();
        cloudEvent[CloudEventAttributes.DataRef] = dataRef;
        var (headers, body) = EncodeStructured(cloudEvent);

        // Act
        var result = _formatter.Decode(headers, body);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal(dataRef, Assert.IsType<Uri>(result.CloudEvent[CloudEventAttributes.DataRef]));
    }

    /// <summary>
    /// A message without headers can't be a CloudEvent in either mode.
    /// </summary>
    [Fact]
    public void DecodeFailsWithUnknownContentModeWithoutHeaders()
    {
        // Act
        var nullHeaders = _formatter.Decode(null, Encoding.UTF8.GetBytes(Data));
        var emptyHeaders = _formatter.Decode([], Encoding.UTF8.GetBytes(Data));

        // Assert
        AssertFailure(nullHeaders, NatsCloudEventDecodeFailureKind.UnknownContentMode, null);
        AssertFailure(emptyHeaders, NatsCloudEventDecodeFailureKind.UnknownContentMode, null);
    }

    /// <summary>
    /// A message with neither a structured <c>Content-Type</c> nor any <c>ce-</c> header isn't a CloudEvent.
    /// </summary>
    [Fact]
    public void DecodeFailsWithUnknownContentModeWithoutCloudEventHeaders()
    {
        // Arrange
        var headers = new NatsHeaders { [ContentTypeHeader] = DataContentType, [NatsMsgIdHeader] = Id };

        // Act
        var result = _formatter.Decode(headers, Encoding.UTF8.GetBytes(Data));

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.UnknownContentMode, null);
    }

    /// <summary>
    /// A binary-mode message without <c>ce-specversion</c> can't be decoded.
    /// </summary>
    [Fact]
    public void DecodeFailsWithMissingSpecVersion()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers.Remove(SpecVersionHeader);

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.MissingSpecVersion, SpecVersionHeader);
    }

    /// <summary>
    /// A spec version the CloudEvents SDK doesn't know can't be decoded.
    /// </summary>
    /// <param name="specVersion">The <c>ce-specversion</c> header value.</param>
    [Theory]
    [InlineData("0.3")]
    [InlineData("2.0")]
    [InlineData("")]
    public void DecodeFailsWithUnsupportedSpecVersion(string specVersion)
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers[SpecVersionHeader] = specVersion;

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.UnsupportedSpecVersion, "specversion");
    }

    /// <summary>
    /// A structured-mode message in another event format, or in batch mode, can't be decoded.
    /// </summary>
    /// <param name="contentType">The <c>Content-Type</c> header value.</param>
    [Theory]
    [MemberData(nameof(UnsupportedStructuredContentTypes))]
    public void DecodeFailsWithUnsupportedContentTypeForBatchAndNonJsonFormats(string contentType)
    {
        // Arrange
        var (headers, body) = EncodeStructured(CreateCloudEvent());
        headers[ContentTypeHeader] = contentType;

        // Act
        var result = _formatter.Decode(headers, body);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.UnsupportedContentType, ContentTypeHeader);
    }

    /// <summary>
    /// A header value that isn't correctly percent-encoded can't be decoded.
    /// </summary>
    /// <param name="headerValue">The header value.</param>
    [Theory]
    [InlineData("%C0%A0")]
    [InlineData("order%2")]
    [InlineData("Zürich")]
    [InlineData("\"unterminated")]
    public void DecodeFailsWithMalformedHeaderValue(string headerValue)
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers["ce-subject"] = headerValue;

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.MalformedHeaderValue, "ce-subject");
    }

    /// <summary>
    /// A <c>ce-</c> header with more than one value can't be decoded: the attribute would be ambiguous.
    /// </summary>
    [Fact]
    public void DecodeFailsWithDuplicateHeader()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers["ce-subject"] = new(["order-1", "order-2"]);

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.DuplicateHeader, "ce-subject");
    }

    /// <summary>
    /// <c>ce-</c> headers whose names differ only in case can't be decoded: the attribute would be ambiguous.
    /// </summary>
    [Fact]
    public void DecodeFailsWithDuplicateHeaderForNamesThatDifferOnlyInCase()
    {
        // Arrange
        var headers = new NatsHeaders(new Dictionary<string, Microsoft.Extensions.Primitives.StringValues>(StringComparer.Ordinal)
        {
            [SpecVersionHeader] = "1.0",
            ["ce-id"] = Id,
            ["ce-source"] = Source,
            ["ce-type"] = Type,
            ["CE-TYPE"] = "com.escendit.sales.order.cancelled.v1",
        });

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        Assert.False(result.IsSuccess);
        Assert.Equal(NatsCloudEventDecodeFailureKind.DuplicateHeader, result.Failure?.Kind);
    }

    /// <summary>
    /// An attribute value the CloudEvents SDK can't parse, such as a malformed <c>time</c>, can't be decoded.
    /// </summary>
    /// <param name="headerName">The header name.</param>
    /// <param name="headerValue">The header value.</param>
    /// <param name="attributeName">The attribute name.</param>
    [Theory]
    [InlineData("ce-time", "yesterday", "time")]
    [InlineData("ce-dataschema", "not%20a%20uri", "dataschema")]
    [InlineData("ce-dataref", "http://[invalid", "dataref")]
    [InlineData("ce-in_valid", "value", "in_valid")]
    public void DecodeFailsWithInvalidAttribute(string headerName, string headerValue, string attributeName)
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers[headerName] = headerValue;

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.InvalidAttribute, attributeName);
    }

    /// <summary>
    /// A binary-mode message without a required attribute can't be decoded.
    /// </summary>
    /// <param name="attributeName">The attribute name.</param>
    [Theory]
    [MemberData(nameof(RequiredAttributes))]
    public void DecodeFailsWithMissingRequiredAttribute(string attributeName)
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers.Remove("ce-" + attributeName);

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.MissingRequiredAttribute, attributeName);
    }

    /// <summary>
    /// A structured-mode message whose payload isn't a JSON CloudEvent can't be decoded.
    /// </summary>
    /// <param name="payload">The payload.</param>
    [Theory]
    [InlineData("{ not json")]
    [InlineData("")]
    [InlineData("[]")]
    [InlineData("{\"specversion\":\"1.0\",\"source\":\"urn:escendit:sales\",\"type\":\"t\"}")]
    [InlineData("{\"specversion\":\"9.9\",\"id\":\"1\",\"source\":\"urn:escendit:sales\",\"type\":\"t\"}")]
    [InlineData("{\"specversion\":\"1.0\",\"id\":\"1\",\"source\":\"urn:escendit:sales\",\"type\":\"t\",\"data_base64\":\"!!\"}")]
    public void DecodeFailsWithMalformedPayloadForInvalidStructuredJson(string payload)
    {
        // Arrange
        var headers = new NatsHeaders { [ContentTypeHeader] = StructuredContentType };

        // Act
        var result = _formatter.Decode(headers, Encoding.UTF8.GetBytes(payload));

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.MalformedPayload, null);
    }

    /// <summary>
    /// A binary-mode message whose body doesn't match its JSON content type can't be decoded.
    /// </summary>
    [Fact]
    public void DecodeFailsWithMalformedPayloadForInvalidBinaryJsonData()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers["ce-datacontenttype"] = DataContentType;

        // Act
        var result = _formatter.Decode(headers, Encoding.UTF8.GetBytes("{ not json"));

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.MalformedPayload, null);
    }

    /// <summary>
    /// The description of a decode failure names the header, never its value, so it's safe to log.
    /// </summary>
    [Fact]
    public void DecodeFailureDescriptionDoesNotContainHeaderValue()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers["ce-subject"] = "secret-customer-name%FF";

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        Assert.False(result.IsSuccess);
        var description = result.Failure.ToString();
        Assert.Contains("ce-subject", description, StringComparison.Ordinal);
        Assert.DoesNotContain("secret", description, StringComparison.Ordinal);
    }

    /// <summary>
    /// Binary data with a non-JSON, non-text content type round-trips as bytes.
    /// </summary>
    [Fact]
    public void BinaryRoundTripKeepsBinaryData()
    {
        // Arrange
        var cloudEvent = CreateCloudEvent();
        cloudEvent.DataContentType = "application/octet-stream";
        cloudEvent.Data = new byte[] { 0x00, 0xFF, 0x7F };
        var message = _formatter.Encode(cloudEvent);

        // Act
        var result = _formatter.Decode(message.Headers, message.Data);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal(new byte[] { 0x00, 0xFF, 0x7F }, Assert.IsType<byte[]>(result.CloudEvent.Data));
    }

    /// <summary>
    /// A <c>Content-Type</c> header with more than one value can't be decoded: the content mode would be ambiguous.
    /// </summary>
    [Fact]
    public void DecodeFailsWithDuplicateHeaderForMultipleContentTypes()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers[ContentTypeHeader] = new([DataContentType, "text/plain"]);

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.DuplicateHeader, ContentTypeHeader);
    }

    /// <summary>
    /// In binary mode, a <c>Content-Type</c> fallback that isn't a valid content type is an invalid
    /// <c>datacontenttype</c>.
    /// </summary>
    [Fact]
    public void DecodeFailsWithInvalidAttributeForUnparsableContentTypeFallback()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers[ContentTypeHeader] = "not a content type";

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.InvalidAttribute, "datacontenttype");
    }

    /// <summary>
    /// A <c>ce-</c> header whose only value is <see langword="null"/> is read as an empty value, so a required
    /// attribute such as <c>id</c> is invalid instead of throwing.
    /// </summary>
    [Fact]
    public void DecodeFailsWithInvalidAttributeForNullCeHeaderValue()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers["ce-id"] = new Microsoft.Extensions.Primitives.StringValues([null]);

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.InvalidAttribute, "id");
    }

    /// <summary>
    /// A <c>Content-Type</c> header whose only value is <see langword="null"/> counts as no content type, so a
    /// binary-mode message decodes without <c>datacontenttype</c>.
    /// </summary>
    [Fact]
    public void DecodeIgnoresNullContentTypeValue()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers[ContentTypeHeader] = new Microsoft.Extensions.Primitives.StringValues([null]);

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Null(result.CloudEvent.DataContentType);
    }

    /// <summary>
    /// A body in a charset .NET doesn't know can't be decoded, in either content mode.
    /// </summary>
    /// <param name="structured">Whether the message is in structured mode.</param>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void DecodeFailsWithMalformedPayloadForUnknownCharset(bool structured)
    {
        // Arrange
        NatsHeaders headers;
        if (structured)
        {
            headers = new NatsHeaders { [ContentTypeHeader] = "application/cloudevents+json; charset=bogus" };
        }
        else
        {
            headers = MinimalBinaryHeaders();
            headers["ce-datacontenttype"] = "text/plain;%20charset=bogus";
        }

        // Act
        var result = _formatter.Decode(headers, Encoding.UTF8.GetBytes("{}"));

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.MalformedPayload, null);
    }

    /// <summary>
    /// A <c>ce-specversion</c> that isn't correctly percent-encoded can't be decoded.
    /// </summary>
    [Fact]
    public void DecodeFailsWithMalformedHeaderValueForSpecVersion()
    {
        // Arrange
        var headers = MinimalBinaryHeaders();
        headers[SpecVersionHeader] = "1%2";

        // Act
        var result = _formatter.Decode(headers, ReadOnlyMemory<byte>.Empty);

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.MalformedHeaderValue, SpecVersionHeader);
    }

    /// <summary>
    /// A structured-mode <c>Content-Type</c> whose parameters can't be parsed isn't supported.
    /// </summary>
    [Fact]
    public void DecodeFailsWithUnsupportedContentTypeForUnparsableStructuredContentType()
    {
        // Arrange
        var headers = new NatsHeaders { [ContentTypeHeader] = "application/cloudevents+json; charset" };

        // Act
        var result = _formatter.Decode(headers, Encoding.UTF8.GetBytes("{}"));

        // Assert
        AssertFailure(result, NatsCloudEventDecodeFailureKind.UnsupportedContentType, ContentTypeHeader);
    }

    /// <summary>
    /// The injected <see cref="CloudEventFormatter"/> encodes the body in binary mode.
    /// </summary>
    [Fact]
    public void EncodeUsesInjectedFormatterForData()
    {
        // Arrange
        var formatter = new NatsCloudEventFormatter(new FixedDataFormatter());

        // Act
        var message = formatter.Encode(CreateCloudEvent());

        // Assert
        Assert.Equal(FixedDataFormatter.Body, message.Data.ToArray());
    }

    /// <summary>
    /// The injected <see cref="CloudEventFormatter"/> decodes the body in binary mode.
    /// </summary>
    [Fact]
    public void DecodeUsesInjectedFormatterForData()
    {
        // Arrange
        var formatter = new NatsCloudEventFormatter(new FixedDataFormatter());

        // Act
        var result = formatter.Decode(MinimalBinaryHeaders(), new byte[] { 0x01 });

        // Assert
        Assert.True(result.IsSuccess, result.Failure?.ToString());
        Assert.Equal(FixedDataFormatter.DecodedData, result.CloudEvent.Data);
    }

    private static CloudEvent CreateCloudEvent() =>
        new(CloudEventAttributes.KnownExtensions)
        {
            Id = Id,
            Source = new Uri(Source, UriKind.RelativeOrAbsolute),
            Type = Type,
            Time = FixedTime,
            DataContentType = DataContentType,
            DataSchema = new Uri(DataSchema),
            Subject = Subject,
            Data = JsonDocument.Parse(Data).RootElement,
        };

    private static NatsHeaders MinimalBinaryHeaders() => new()
    {
        [SpecVersionHeader] = "1.0",
        ["ce-id"] = Id,
        ["ce-source"] = Source,
        ["ce-type"] = Type,
    };

    private static (NatsHeaders Headers, ReadOnlyMemory<byte> Body) EncodeStructured(CloudEvent cloudEvent)
    {
        var body = new JsonEventFormatter().EncodeStructuredModeMessage(cloudEvent, out var contentType);
        return (new NatsHeaders { [ContentTypeHeader] = contentType.ToString() }, body);
    }

    private static void AssertFailure(
        NatsCloudEventDecodeResult result,
        NatsCloudEventDecodeFailureKind kind,
        string? name)
    {
        Assert.False(result.IsSuccess);
        Assert.Null(result.CloudEvent);
        Assert.Equal(new NatsCloudEventDecodeFailure(kind, name), result.Failure);
    }

    /// <summary>
    /// A <see cref="CloudEventFormatter"/> fake that encodes every event's data as the same body, and decodes every
    /// body as the same data.
    /// </summary>
    private sealed class FixedDataFormatter : CloudEventFormatter
    {
        public const string DecodedData = "decoded by the injected formatter";

        public static readonly byte[] Body = [0xCA, 0xFE];

        public override ReadOnlyMemory<byte> EncodeBinaryModeEventData(CloudEvent cloudEvent) => Body;

        public override void DecodeBinaryModeEventData(ReadOnlyMemory<byte> body, CloudEvent cloudEvent) =>
            cloudEvent.Data = DecodedData;

        public override CloudEvent DecodeStructuredModeMessage(
            ReadOnlyMemory<byte> body,
            System.Net.Mime.ContentType? contentType,
            IEnumerable<CloudEventAttribute>? extensionAttributes) => throw new NotSupportedException();

        public override ReadOnlyMemory<byte> EncodeStructuredModeMessage(
            CloudEvent cloudEvent,
            out System.Net.Mime.ContentType contentType) => throw new NotSupportedException();

        public override IReadOnlyList<CloudEvent> DecodeBatchModeMessage(
            ReadOnlyMemory<byte> body,
            System.Net.Mime.ContentType? contentType,
            IEnumerable<CloudEventAttribute>? extensionAttributes) => throw new NotSupportedException();

        public override ReadOnlyMemory<byte> EncodeBatchModeMessage(
            IEnumerable<CloudEvent> cloudEvents,
            out System.Net.Mime.ContentType contentType) => throw new NotSupportedException();
    }
}
