// <copyright file="DataFormatInfoService.cs" company="Motion Applied Ltd.">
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

using System.Collections.Concurrent;

using MA.Common.Abstractions;
using MA.DataPlatforms.Secu4.RouteSubscriberComponent.Abstractions;
using MA.DataPlatforms.Secu4.Routing.Contracts;
using MA.Streaming.Abstraction;
using MA.Streaming.Contracts;
using MA.Streaming.Core.Abstractions;
using MA.Streaming.PrometheusMetrics;

namespace MA.Streaming.Core.DataFormatManagement;

public class DataFormatInfoService : IDataFormatInfoService
{
    private const uint DefaultStartupRouteTimeoutSeconds = 60;
    private const int StartupPollIntervalMs = 100;

    private readonly IDataFormatRoutesFactory dataFormatRoutesFactory;
    private readonly IDataSourcesRepository dataSourcesRepository;
    private readonly IDataFormatRouteSubscriberFactory dataFormatRouteSubscriberFactory;
    private readonly IInMemoryRepository<string, List<DataFormatRecord>> dataSourceDataFormatsRepository;
    private readonly IInMemoryRepository<(string, string, DataFormatTypeDto), DataFormatRecord> stringToDataRecordRepository;
    private readonly IInMemoryRepository<(string, ulong, DataFormatTypeDto), DataFormatRecord> ulongIdToDataRecordRepository;
    private readonly IDtoFromByteFactory<PacketDto> packetDtoFromByteFactory;
    private readonly IDtoFromByteFactory<DataFormatDefinitionPacketDto> dataFormatDefinitionPacketFromByteFactory;
    private readonly IParameterListKeyIdentifierCreator parameterListKeyIdentifierCreator;
    private readonly IRoutingMappingInfoRepository routingMappingInfoRepository;
    private readonly ILogger logger;

    private readonly object startingLock = new();
    private readonly string dataFormatDefinitionPacketTypeName;
    private readonly List<IRouteSubscriber> dataFormatRouteSubscribers = [];
    private readonly ConcurrentDictionary<string, byte> dataSourcesWithPackets = new();
    private readonly uint initialisationTimeoutSeconds;
    private readonly uint startupRouteTimeoutSeconds;
    private bool started;
    private bool startedSuccessfully;
    private long lastPacketTimeTicks = DateTime.UtcNow.Ticks;

    public DataFormatInfoService(
        IStreamingApiConfigurationProvider apiConfigurationProvider,
        IDataFormatRoutesFactory dataFormatRoutesFactory,
        IDataSourcesRepository dataSourcesRepository,
        IDataFormatRouteSubscriberFactory dataFormatRouteSubscriberFactory,
        IInMemoryRepository<(string, string, DataFormatTypeDto), DataFormatRecord> stringToDataRecordRepository,
        IInMemoryRepository<(string, ulong, DataFormatTypeDto), DataFormatRecord> ulongIdToDataRecordRepository,
        IInMemoryRepository<string, List<DataFormatRecord>> dataSourceDataFormatsRepository,
        IDtoFromByteFactory<PacketDto> packetDtoFromByteFactory,
        IDtoFromByteFactory<DataFormatDefinitionPacketDto> dataFormatDefinitionPacketFromByteFactory,
        ITypeNameProvider typeNameProvider,
        IParameterListKeyIdentifierCreator parameterListKeyIdentifierCreator,
        IRoutingMappingInfoRepository routingMappingInfoRepository,
        ILogger logger)
    {
        this.dataFormatRoutesFactory = dataFormatRoutesFactory;
        this.dataSourcesRepository = dataSourcesRepository;
        this.dataFormatRouteSubscriberFactory = dataFormatRouteSubscriberFactory;
        this.stringToDataRecordRepository = stringToDataRecordRepository;
        this.ulongIdToDataRecordRepository = ulongIdToDataRecordRepository;
        this.packetDtoFromByteFactory = packetDtoFromByteFactory;
        this.dataFormatDefinitionPacketFromByteFactory = dataFormatDefinitionPacketFromByteFactory;
        this.parameterListKeyIdentifierCreator = parameterListKeyIdentifierCreator;
        this.routingMappingInfoRepository = routingMappingInfoRepository;
        this.logger = logger;
        this.dataSourceDataFormatsRepository = dataSourceDataFormatsRepository;
        this.dataFormatDefinitionPacketTypeName = typeNameProvider.DataFormatDefinitionPacketTypeName;
        var apiConfiguration = apiConfigurationProvider.Provide();
        this.initialisationTimeoutSeconds = apiConfiguration.InitialisationTimeoutSeconds > 1
            ? apiConfiguration.InitialisationTimeoutSeconds
            : 3;

        // The hard timeout must exceed the idle window, otherwise startup could never succeed.
        this.startupRouteTimeoutSeconds = Math.Max(
            apiConfiguration.StartupRouteTimeoutSeconds > 0 ? apiConfiguration.StartupRouteTimeoutSeconds : DefaultStartupRouteTimeoutSeconds,
            this.initialisationTimeoutSeconds + 1);
    }

    public event EventHandler<DataFormatRecord>? NewRecordFound;

    public event EventHandler<DateTime>? ServiceStarted;

    public event EventHandler<DateTime>? ServiceStopped;

    public IReadOnlyList<IRouteSubscriber> RouteSubscribers => this.dataFormatRouteSubscribers;

    public void Add(string dataSource, IReadOnlyList<string> identifiers, ulong dataFormatId, DataFormatTypeDto formatTypeDto)
    {
        var stringIdentifiersKey = this.parameterListKeyIdentifierCreator.Create(identifiers);

        this.AddDataFormatRecordToRepositories(dataSource, stringIdentifiersKey, identifiers, dataFormatId, formatTypeDto);
    }

    public DataFormatRecord? GetByDataFormatId(string dataSource, ulong dataFormatId, DataFormatTypeDto formatTypeDto)
    {
        return this.ulongIdToDataRecordRepository.Get((dataSource, dataFormatId, formatTypeDto));
    }

    public DataFormatRecord? GetByIdentifier(string dataSource, IReadOnlyList<string> identifiers, DataFormatTypeDto formatTypeDto)
    {
        var stringIdentifiersKey = this.parameterListKeyIdentifierCreator.Create(identifiers);
        return this.stringToDataRecordRepository.Get((dataSource, stringIdentifiersKey, formatTypeDto));
    }

    public IReadOnlyList<DataFormatRecord> GetDataSourceDataFormats(string datasource)
    {
        return this.dataSourceDataFormatsRepository.Get(datasource) ?? [];
    }

    public bool Start()
    {
        lock (this.startingLock)
        {
            if (this.started)
            {
                return this.startedSuccessfully;
            }

            this.started = true;
            try
            {
                this.dataSourcesRepository.Initiate();
                var preExistDataSources = this.dataSourcesRepository.GetAll();
                foreach (var preExistDataSource in preExistDataSources)
                {
                    this.dataSourceDataFormatsRepository.AddOrUpdate(preExistDataSource, []);
                }

                this.dataSourcesRepository.DataSourceAdded += this.DataSourcesRepository_DataSourceAdded;
                if (!this.CreateRouteSubscriberAndStartsSubscribing(preExistDataSources))
                {
                    return false;
                }

                this.startedSuccessfully = true;
                this.ServiceStarted?.Invoke(this, DateTime.UtcNow);
                return true;
            }
            catch (Exception ex)
            {
                this.logger.Error(ex.ToString());
                return false;
            }
        }
    }

    public void Stop()
    {
        IRouteSubscriber[] subscribers;
        lock (this.dataFormatRouteSubscribers)
        {
            subscribers = [.. this.dataFormatRouteSubscribers];
        }

        foreach (var subscriber in subscribers)
        {
            subscriber.Unsubscribe();
            subscriber.PacketReceived -= this.DataFormatRouteSubscriberPacketReceived;
        }

        this.ServiceStopped?.Invoke(this, DateTime.UtcNow);
    }

    private bool CreateRouteSubscriberAndStartsSubscribing(IReadOnlyList<string> dataSourcesToSubscribe)
    {
        if (dataSourcesToSubscribe.Count < 1)
        {
            return true;
        }

        var routeSubscriber = this.dataFormatRouteSubscriberFactory.Create(this.dataFormatRoutesFactory.Create(dataSourcesToSubscribe));
        lock (this.dataFormatRouteSubscribers)
        {
            this.dataFormatRouteSubscribers.Add(routeSubscriber);
        }

        routeSubscriber.PacketReceived += this.DataFormatRouteSubscriberPacketReceived;
        Interlocked.Exchange(ref this.lastPacketTimeTicks, DateTime.UtcNow.Ticks);
        routeSubscriber.Subscribe();
        return this.WaitForRoutesToGoIdle(dataSourcesToSubscribe);
    }

    // Each caller polls for itself so concurrent callers can never strand one another,
    // and a hard timeout guarantees the call returns even if the routes never settle.
    private bool WaitForRoutesToGoIdle(IReadOnlyList<string> dataSourcesToSubscribe)
    {
        var deadline = DateTime.UtcNow.AddSeconds(this.startupRouteTimeoutSeconds);
        while (true)
        {
            var now = DateTime.UtcNow;
            var lastPacketTime = new DateTime(Interlocked.Read(ref this.lastPacketTimeTicks), DateTimeKind.Utc);
            if ((now - lastPacketTime).TotalSeconds >= this.initialisationTimeoutSeconds)
            {
                return true;
            }

            if (now >= deadline)
            {
                var silentDataSources = dataSourcesToSubscribe.Where(i => !this.dataSourcesWithPackets.ContainsKey(i)).ToList();
                this.logger.Error(
                    $"Timed out after {this.startupRouteTimeoutSeconds}s waiting for data format routes to finish startup processing. " +
                    $"Data sources with no packets received: {(silentDataSources.Count > 0 ? string.Join(", ", silentDataSources) : "none")}. " +
                    $"Requested data sources: {string.Join(", ", dataSourcesToSubscribe)}.");
                return false;
            }

            Thread.Sleep(StartupPollIntervalMs);
        }
    }

    private void DataSourcesRepository_DataSourceAdded(object? sender, string e)
    {
        if (string.IsNullOrEmpty(e))
        {
            return;
        }

        try
        {
            this.dataSourceDataFormatsRepository.AddOrUpdate(e, []);
            this.CreateRouteSubscriberAndStartsSubscribing([e]);
        }
        catch (Exception ex)
        {
            this.logger.Error($"Failed to subscribe to data format route for data source '{e}': {ex}");
        }
    }

    private void DataFormatRouteSubscriberPacketReceived(object? sender, RoutingDataPacket e)
    {
        try
        {
            Interlocked.Exchange(ref this.lastPacketTimeTicks, DateTime.UtcNow.Ticks);
            var receivedDataSource = this.routingMappingInfoRepository.GetRouteInfo(e.Route)?.RouteNameInfo.DataSource;
            if (receivedDataSource is not null)
            {
                this.dataSourcesWithPackets.TryAdd(receivedDataSource, 0);
            }

            var packet = this.GetPacket(e);
            if (packet is null)
            {
                return;
            }

            if (packet.Type != this.dataFormatDefinitionPacketTypeName)
            {
                return;
            }

            this.HandleDataFormatDefinitionPacketReceived(packet, e.Route);
            foreach (var dataSource in this.dataSourcesRepository.GetAll())
            {
                var foundRecords = this.dataSourceDataFormatsRepository.Get(dataSource);
                MetricProviders.NumberOfDataFormats.WithLabels(dataSource).Set(foundRecords?.Count ?? 0);
            }
        }
        catch (Exception exception)
        {
            this.logger.Error(
                $"error happened when reading session packet info from session topic. exception :{Environment.NewLine}{exception}");
        }
    }

    private PacketDto? GetPacket(RoutingDataPacket e)
    {
        var packet = this.packetDtoFromByteFactory.ToDto(e.Message);
        return packet;
    }

    private void HandleDataFormatDefinitionPacketReceived(PacketDto packet, string topic)
    {
        var dataSourceRoutingMappingInfo = this.routingMappingInfoRepository.GetRouteInfo(topic);
        if (dataSourceRoutingMappingInfo is null)
        {
            this.logger.Error($"No routing mapping info found for topic: {topic} in data format service");
            return;
        }

        var dataFormatDefinitionPacketDto = this.dataFormatDefinitionPacketFromByteFactory.ToDto(packet.Content);
        if (dataFormatDefinitionPacketDto is null)
        {
            return;
        }

        var dataFormatId = dataFormatDefinitionPacketDto.Identifier;
        var stringIdentifierKey = dataFormatDefinitionPacketDto.ContentIdentifiersKey;
        var stringIdentifiers = dataFormatDefinitionPacketDto.ContentIdentifiers;
        var dataFormatTypeDto = dataFormatDefinitionPacketDto.DataFormatTypeDto;

        this.AddDataFormatRecordToRepositories(dataSourceRoutingMappingInfo.RouteNameInfo.DataSource, stringIdentifierKey, stringIdentifiers, dataFormatId, dataFormatTypeDto);
    }

  
    private void AddDataFormatRecordToRepositories(
        string dataSource,
        string stringIdentifierKey,
        IReadOnlyList<string> stringIdentifiers,
        ulong dataFormatId,
        DataFormatTypeDto dataFormatTypeDto)
    {
        var stringValueTupleKey = (
            dataSource,
            stringIdentifierKey,
            dataFormatTypeDto);

        var dataFormatRecord = this.stringToDataRecordRepository.Get(stringValueTupleKey);
        var newRecord = false;

        if (dataFormatRecord != null)
        {
            dataFormatRecord.AddIdentifier(dataFormatId);
        }
        else
        {
            dataFormatRecord = new DataFormatRecord(
                dataSource,
                stringIdentifierKey,
                stringIdentifiers,
                dataFormatTypeDto,
                dataFormatId);
            this.stringToDataRecordRepository.AddOrUpdate(stringValueTupleKey, dataFormatRecord);
            var lstDataFormats = this.dataSourceDataFormatsRepository.Get(dataSource);
            if (lstDataFormats == null)
            {
                this.dataSourceDataFormatsRepository.AddOrUpdate(dataSource, [dataFormatRecord]);
            }
            else
            {
                lstDataFormats.Add(dataFormatRecord);
            }

            newRecord = true;
        }

        var ulongValueTupleKey = (
            dataSource,
            dataFormatId,
            dataFormatTypeDto);

        var ulongFoundItem = this.ulongIdToDataRecordRepository.Get(ulongValueTupleKey);

        if (ulongFoundItem == null)
        {
            this.ulongIdToDataRecordRepository.AddOrUpdate(ulongValueTupleKey, dataFormatRecord);
            newRecord = true;
        }

        if (newRecord)
        {
            this.NewRecordFound?.Invoke(this, dataFormatRecord);
        }
    }
}
