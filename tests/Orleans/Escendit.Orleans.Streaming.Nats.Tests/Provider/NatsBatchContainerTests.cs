// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Text;
using System.Text.Json;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Runtime;
using global::Orleans.Serialization;
using global::Orleans.Streams;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsBatchContainer"/>.
/// </summary>
public sealed class NatsBatchContainerTests : IDisposable
{
    private const string JsonData = "{\"orderId\":\"order-12345\",\"total\":42.5}";

    private static readonly StreamId PlacedStream = StreamId.Create("sales.order.placed.v1", "org-01/order-12345");

    private readonly ServiceProvider _services = new ServiceCollection().AddSerializer().BuildServiceProvider();

    /// <summary>
    /// The kinds of event data a container carries.
    /// </summary>
    public enum DataKind
    {
        /// <summary>
        /// JSON data.
        /// </summary>
        Json,

        /// <summary>
        /// Binary data.
        /// </summary>
        Binary,

        /// <summary>
        /// Text data.
        /// </summary>
        Text,

        /// <summary>
        /// No data.
        /// </summary>
        None,
    }

    /// <summary>
    /// <see cref="IBatchContainer.GetEvents{T}"/> yields the CloudEvent with the container's token when asked for
    /// CloudEvents.
    /// </summary>
    [Fact]
    public void GetEventsYieldsCloudEventWithToken()
    {
        var cloudEvent = CreateEvent(DataKind.Json);
        var token = new NatsStreamSequenceToken(10, 10, 0);
        var container = new NatsBatchContainer(PlacedStream, token, cloudEvent);

        var events = container.GetEvents<CloudEvent>().ToList();

        var (item, itemToken) = Assert.Single(events);
        Assert.Same(cloudEvent, item);
        Assert.Equal(token, itemToken);
    }

    /// <summary>
    /// <see cref="IBatchContainer.GetEvents{T}"/> yields nothing for a type the CloudEvent isn't.
    /// </summary>
    [Fact]
    public void GetEventsYieldsNothingForOtherType()
    {
        var container = new NatsBatchContainer(PlacedStream, new NatsStreamSequenceToken(10, 10, 0), CreateEvent(DataKind.Json));

        var events = container.GetEvents<string>();

        Assert.Empty(events);
    }

    /// <summary>
    /// The container has the stream and the token it was created with.
    /// </summary>
    [Fact]
    public void ContainerHasStreamIdAndToken()
    {
        var token = new NatsStreamSequenceToken(10, 20, 1);

        IBatchContainer container = new NatsBatchContainer(PlacedStream, token, CreateEvent(DataKind.Json));

        Assert.Equal(PlacedStream, container.StreamId);
        Assert.Same(token, container.SequenceToken);
    }

    /// <summary>
    /// The container carries no request context: the trace context travels in the CloudEvent attributes.
    /// </summary>
    [Fact]
    public void ImportRequestContextReturnsFalse()
    {
        var container = new NatsBatchContainer(PlacedStream, new NatsStreamSequenceToken(10, 10, 0), CreateEvent(DataKind.Json));

        Assert.False(container.ImportRequestContext());
    }

    /// <summary>
    /// A container survives a round trip through the Orleans serializer with its stream, its token, every attribute
    /// of the CloudEvent including the extensions, and the data.
    /// </summary>
    /// <param name="dataKind">The kind of event data.</param>
    [Theory]
    [InlineData(DataKind.Json)]
    [InlineData(DataKind.Binary)]
    [InlineData(DataKind.Text)]
    [InlineData(DataKind.None)]
    public void ContainerSurvivesOrleansSerializationRoundTrip(DataKind dataKind)
    {
        var cloudEvent = CreateEvent(dataKind);
        var token = new NatsStreamSequenceToken(10, 20, 1);
        var container = new NatsBatchContainer(PlacedStream, token, cloudEvent);
        var serializer = _services.GetRequiredService<Serializer>();

        var copy = serializer.Deserialize<IBatchContainer>(serializer.SerializeToArray<IBatchContainer>(container));

        Assert.IsType<NatsBatchContainer>(copy);
        Assert.Equal(PlacedStream, copy.StreamId);
        Assert.Equal(token, copy.SequenceToken);
        var (copiedEvent, copiedToken) = Assert.Single(copy.GetEvents<CloudEvent>());
        Assert.Equal(token, copiedToken);
        Assert.Equal(FormatAttributes(cloudEvent), FormatAttributes(copiedEvent));
        AssertSameData(dataKind, cloudEvent.Data, copiedEvent.Data);
    }

    /// <inheritdoc />
    public void Dispose() => _services.Dispose();

    private static CloudEvent CreateEvent(DataKind dataKind)
    {
        var cloudEvent = new CloudEvent(CloudEventAttributes.KnownExtensions)
        {
            Id = "evt-0001",
            Source = new Uri("urn:escendit:sales"),
            Type = "com.escendit.sales.order.placed.v1",
            Time = new DateTimeOffset(2026, 12, 18, 10, 15, 30, TimeSpan.Zero),
            DataSchema = new Uri("https://schemas.escendit.com/sales/order-placed/v1.json"),
            Subject = "order-12345",
        };
        cloudEvent[CloudEventAttributes.PartitionKey] = "org-01/sales/order/order-12345";
        cloudEvent[CloudEventAttributes.Organization] = "org-01";
        cloudEvent[CloudEventAttributes.TraceParent] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        cloudEvent[CloudEventAttributes.CorrelationId] = "corr-0001";
        cloudEvent[CloudEventAttributes.DataRef] = new Uri("https://blobs.escendit.com/orders/order-12345");

        switch (dataKind)
        {
            case DataKind.Json:
                cloudEvent.DataContentType = "application/json";
                cloudEvent.Data = JsonDocument.Parse(JsonData).RootElement;
                break;
            case DataKind.Binary:
                cloudEvent.DataContentType = "application/octet-stream";
                cloudEvent.Data = new byte[] { 0x00, 0x01, 0xFE, 0xFF };
                break;
            case DataKind.Text:
                cloudEvent.DataContentType = "text/plain";
                cloudEvent.Data = "order placed";
                break;
            case DataKind.None:
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(dataKind), dataKind, null);
        }

        return cloudEvent;
    }

    private static Dictionary<string, string> FormatAttributes(CloudEvent cloudEvent) =>
        cloudEvent.GetPopulatedAttributes()
            .ToDictionary(pair => pair.Key.Name, pair => pair.Key.Format(pair.Value), StringComparer.Ordinal);

    private static void AssertSameData(DataKind dataKind, object? expected, object? actual)
    {
        switch (dataKind)
        {
            case DataKind.Json:
                Assert.Equal(
                    ((JsonElement)expected!).GetRawText(),
                    Assert.IsType<JsonElement>(actual).GetRawText());
                break;
            case DataKind.Binary:
                Assert.Equal((byte[])expected!, Assert.IsType<byte[]>(actual));
                break;
            case DataKind.Text:
                Assert.Equal((string)expected!, actual is byte[] bytes ? Encoding.UTF8.GetString(bytes) : actual);
                break;
            case DataKind.None:
                Assert.Null(actual);
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(dataKind), dataKind, null);
        }
    }
}
