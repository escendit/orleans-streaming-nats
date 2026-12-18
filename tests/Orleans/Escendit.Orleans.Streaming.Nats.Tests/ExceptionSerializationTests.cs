// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests;

using global::Orleans.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

/// <summary>
/// Tests that the provider's exceptions keep their type and message through the Orleans serializer, so a producer
/// behind a grain call can still catch them: <see cref="OrganizationMismatchException"/>,
/// <see cref="StreamMappingMismatchException"/>, and <see cref="NatsPublishException"/>.
/// </summary>
public sealed class ExceptionSerializationTests : IDisposable
{
    private readonly ServiceProvider _services = new ServiceCollection().AddSerializer().BuildServiceProvider();

    /// <summary>
    /// Gets an instance of every exception the publish path throws.
    /// </summary>
    /// <returns>The exceptions.</returns>
    public static TheoryData<Exception> Exceptions() =>
    [
        new OrganizationMismatchException("organization mismatch"),
        new StreamMappingMismatchException("mapping mismatch"),
        new NatsPublishException("publish failed"),
    ];

    /// <summary>
    /// An exception survives a round trip through the Orleans serializer with its type and message.
    /// </summary>
    /// <param name="exception">The exception.</param>
    [Theory]
    [MemberData(nameof(Exceptions))]
    public void ExceptionRoundTripsWithTypeAndMessage(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        var serializer = _services.GetRequiredService<Serializer>();

        var copy = serializer.Deserialize<Exception>(serializer.SerializeToArray<Exception>(exception));

        Assert.IsType(exception.GetType(), copy);
        Assert.Equal(exception.Message, copy.Message);
    }

    /// <inheritdoc />
    public void Dispose() => _services.Dispose();
}
