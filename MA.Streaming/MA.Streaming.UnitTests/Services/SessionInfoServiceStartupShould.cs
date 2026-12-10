// <copyright file="SessionInfoServiceStartupShould.cs" company="Motion Applied Ltd.">
//
// Copyright 2025 Motion Applied Ltd
// 
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// </copyright>

using FluentAssertions;

using MA.Common.Abstractions;
using MA.DataPlatforms.Secu4.RouteSubscriberComponent.Abstractions;
using MA.DataPlatforms.Secu4.Routing.Contracts;
using MA.Streaming.Abstraction;
using MA.Streaming.Contracts;
using MA.Streaming.Core.Abstractions;
using MA.Streaming.Core.SessionManagement;

using NSubstitute;

using Xunit;

namespace MA.Streaming.UnitTests.Services;

public class SessionInfoServiceStartupShould
{
    [Fact]
    public async Task Return_Within_Startup_Timeout_When_Session_Route_Never_Goes_Idle()
    {
        var configProvider = Substitute.For<IStreamingApiConfigurationProvider>();
        configProvider.Provide().Returns(Substitute.For<IStreamingApiConfiguration>());
        configProvider.Provide().InitialisationTimeoutSeconds.Returns(2u);
        configProvider.Provide().StartupRouteTimeoutSeconds.Returns(3u);

        var subscriber = Substitute.For<IRouteSubscriber>();
        var subscriberFactory = Substitute.For<ISessionRouteSubscriberFactory>();
        subscriberFactory.Create().Returns(subscriber);

        var sut = new SessionInfoService(
            configProvider,
            Substitute.For<IInMemoryRepository<string, SessionDetailRecord>>(),
            subscriberFactory,
            Substitute.For<ILogger>(),
            Substitute.For<IDtoFromByteFactory<PacketDto>>(),
            Substitute.For<IDtoFromByteFactory<SessionInfoPacketDto>>(),
            Substitute.For<IDtoFromByteFactory<NewSessionPacketDto>>(),
            Substitute.For<IDtoFromByteFactory<EndOfSessionPacketDto>>(),
            Substitute.For<ITypeNameProvider>(),
            Substitute.For<IKafkaRouteInfoCreator>(),
            Substitute.For<IDataSourcesRepository>());

        // Packets keep arriving so the idle window is never reached.
        using var cts = new CancellationTokenSource();
        var packetPump = Task.Run(
            async () =>
            {
                while (!cts.IsCancellationRequested)
                {
                    subscriber.PacketReceived += Raise.Event<EventHandler<RoutingDataPacket>>(
                        this,
                        new RoutingDataPacket([], "route", DateTime.UtcNow, "key"));
                    await Task.Delay(100);
                }
            });

        var startTask = Task.Run(() => sut.Start());
        var finished = await Task.WhenAny(startTask, Task.Delay(TimeSpan.FromSeconds(15)));
        cts.Cancel();
        await packetPump;

        finished.Should().BeSameAs(startTask, "startup must be bounded by StartupRouteTimeoutSeconds");
    }
}
