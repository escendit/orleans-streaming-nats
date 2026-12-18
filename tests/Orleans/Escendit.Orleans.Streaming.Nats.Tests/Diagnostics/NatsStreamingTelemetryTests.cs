// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Diagnostics;

using Escendit.Orleans.Streaming.Nats.Diagnostics;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamingTelemetry"/>.
/// </summary>
public class NatsStreamingTelemetryTests
{
    /// <summary>
    /// The activity source and the meter are named after the library, so one name enables both.
    /// </summary>
    [Fact]
    public void NameIsAssemblyName()
    {
        var assemblyName = typeof(NatsStreamingTelemetry).Assembly.GetName().Name;

        Assert.Equal("Escendit.Orleans.Streaming.Nats", assemblyName);
        Assert.Equal("Escendit.Orleans.Streaming.Nats", NatsStreamingTelemetry.Name);
        Assert.Equal("Escendit.Orleans.Streaming.Nats", NatsStreamingTelemetry.ActivitySource.Name);
    }
}
