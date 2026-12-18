// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Mapping;
using global::Orleans.Runtime;

/// <summary>
/// An <see cref="ICloudEventStreamIdMapper"/> that maps like <see cref="DefaultCloudEventStreamIdMapper"/>, but
/// throws a configured exception for one CloudEvent <c>id</c>, like a custom mapper that breaks its contract.
/// </summary>
internal sealed class FakeCloudEventStreamIdMapper : ICloudEventStreamIdMapper
{
    private readonly DefaultCloudEventStreamIdMapper _inner = new();

    /// <summary>
    /// Gets or sets the CloudEvent <c>id</c> the mapper throws for, or <see langword="null"/> for none.
    /// </summary>
    /// <value>The CloudEvent <c>id</c>.</value>
    public string? ThrowForId { get; set; }

    /// <summary>
    /// Gets or sets the exception the mapper throws for <see cref="ThrowForId"/>.
    /// </summary>
    /// <value>The exception.</value>
    public Exception Exception { get; set; } = new InvalidOperationException("The mapper failed.");

    /// <inheritdoc />
    public StreamId GetStreamId(CloudEvent cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);

        if (cloudEvent.Id == ThrowForId)
        {
            throw Exception;
        }

        return _inner.GetStreamId(cloudEvent);
    }
}
