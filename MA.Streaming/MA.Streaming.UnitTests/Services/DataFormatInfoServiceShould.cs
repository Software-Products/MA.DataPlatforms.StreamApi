// <copyright file="DataFormatInfoServiceShould.cs" company="Motion Applied Ltd.">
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
using MA.Streaming.Core.DataFormatManagement;

using NSubstitute;

using Xunit;

namespace MA.Streaming.UnitTests.Services;

public class DataFormatInfoServiceShould
{
    private readonly IDataSourcesRepository dataSourcesRepository = Substitute.For<IDataSourcesRepository>();
    private readonly IStreamingApiConfigurationProvider configProvider = Substitute.For<IStreamingApiConfigurationProvider>();
    private readonly IDataFormatRouteSubscriberFactory subscriberFactory = Substitute.For<IDataFormatRouteSubscriberFactory>();
    private readonly ILogger logger = Substitute.For<ILogger>();

    public DataFormatInfoServiceShould()
    {
        this.dataSourcesRepository.GetAll().Returns(new List<string> { "A" });
        this.configProvider.Provide().Returns(Substitute.For<IStreamingApiConfiguration>());
        this.configProvider.Provide().InitialisationTimeoutSeconds.Returns(2u);
    }

    [Fact]
    public async Task Not_Block_Forever_When_Two_Callers_Wait_And_Routes_Have_No_Packets()
    {
        this.subscriberFactory.Create(Arg.Any<IReadOnlyList<KafkaRoute>>()).Returns(_ => Substitute.For<IRouteSubscriber>());
        var sut = this.CreateSut();

        var startTask = Task.Run(sut.Start);
        await Task.Delay(500);
        var addedTask = Task.Run(() => this.dataSourcesRepository.DataSourceAdded += Raise.Event<EventHandler<string>>(this, "B"));

        var both = Task.WhenAll(startTask, addedTask);
        var finished = await Task.WhenAny(both, Task.Delay(TimeSpan.FromSeconds(15)));

        finished.Should().BeSameAs(both, "both callers must return even though no route produced a packet");
        (await startTask).Should().BeTrue();
    }

    [Fact]
    public async Task Fail_Start_And_Log_Data_Source_When_Route_Never_Settles()
    {
        this.configProvider.Provide().StartupRouteTimeoutSeconds.Returns(3u);

        var subscriber = Substitute.For<IRouteSubscriber>();
        this.subscriberFactory.Create(Arg.Any<IReadOnlyList<KafkaRoute>>()).Returns(subscriber);
        var sut = this.CreateSut();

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

        var startTask = Task.Run(sut.Start);
        var finished = await Task.WhenAny(startTask, Task.Delay(TimeSpan.FromSeconds(15)));
        cts.Cancel();
        await packetPump;

        finished.Should().BeSameAs(startTask, "the hard timeout must bound startup");
        (await startTask).Should().BeFalse();
        this.logger.Received().Error(Arg.Is<string>(s => s.Contains("Timed out") && s.Contains("A")));
    }

    private DataFormatInfoService CreateSut()
    {
        var typeNameProvider = Substitute.For<ITypeNameProvider>();
        typeNameProvider.DataFormatDefinitionPacketTypeName.Returns("DataFormatDefinition");

        return new DataFormatInfoService(
            this.configProvider,
            Substitute.For<IDataFormatRoutesFactory>(),
            this.dataSourcesRepository,
            this.subscriberFactory,
            Substitute.For<IInMemoryRepository<(string, string, DataFormatTypeDto), DataFormatRecord>>(),
            Substitute.For<IInMemoryRepository<(string, ulong, DataFormatTypeDto), DataFormatRecord>>(),
            Substitute.For<IInMemoryRepository<string, List<DataFormatRecord>>>(),
            Substitute.For<IDtoFromByteFactory<PacketDto>>(),
            Substitute.For<IDtoFromByteFactory<DataFormatDefinitionPacketDto>>(),
            typeNameProvider,
            Substitute.For<IParameterListKeyIdentifierCreator>(),
            Substitute.For<IRoutingMappingInfoRepository>(),
            this.logger);
    }
}
