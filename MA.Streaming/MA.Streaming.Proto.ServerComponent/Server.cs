// <copyright file="Server.cs" company="Motion Applied Ltd.">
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

using MA.Common.Abstractions;
using MA.DataPlatforms.Secu4.RouterComponent;
using MA.DataPlatforms.Secu4.RouteSubscriberComponent;
using MA.DataPlatforms.Secu4.Routing.Shared.Abstractions;
using MA.Streaming.Abstraction;
using MA.Streaming.Core.Configs;
using MA.Streaming.Proto.Core.Abstractions;
using MA.Streaming.Proto.Core.Services;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;

using ILogger = MA.Common.Abstractions.ILogger;

namespace MA.Streaming.Proto.ServerComponent;

public sealed class Server : IServer
{
    private const int ExpectedUrlCount = 1; // HTTP 
    private readonly IStreamingApiConfiguration streamingApiConfiguration;
    private readonly ICancellationTokenSourceProvider cancellationTokenSourceProvider;
    private readonly IKafkaBrokerAvailabilityChecker kafkaBrokerAvailabilityChecker;
    private readonly ILoggingDirectoryProvider loggingDirectoryProvider;
    private readonly bool registerServices;
    private WebApplication? webApp;
    private bool disposed;
    private IRouteReadingWritingComponentRepository<KafkaRouter>? routerRepository;
    private IRouteReadingWritingComponentRepository<KafkaRouteSubscriber>? routeSubscriberRepository;
    private readonly ILogger? logger;
    private readonly int grpcMaxSendMessageSize;
    private readonly int grpcMaxReceiveMessageSize;
    private readonly IKafkaSecurityConfigurationProvider? kafkaSecurityConfigProvider;

    public Server(
        IStreamingApiConfiguration streamingApiConfiguration,
        ICancellationTokenSourceProvider cancellationTokenSourceProvider,
        IKafkaBrokerAvailabilityChecker kafkaBrokerAvailabilityChecker,
        ILoggingDirectoryProvider loggingDirectoryProvider,
        bool registerServices = false,
        ILogger? logger = null,
        int? grpcMaxSendMessageSize = null,
        int? grpcMaxReceiveMessageSize = null,
        IKafkaSecurityConfigurationProvider? kafkaSecurityConfigProvider = null)
    {
        this.streamingApiConfiguration = streamingApiConfiguration;
        this.cancellationTokenSourceProvider = cancellationTokenSourceProvider;
        this.kafkaBrokerAvailabilityChecker = kafkaBrokerAvailabilityChecker;
        this.loggingDirectoryProvider = loggingDirectoryProvider;
        this.registerServices = registerServices;
        this.logger = logger;
        this.grpcMaxSendMessageSize = grpcMaxSendMessageSize ?? 4 * 1024 * 1024; //4 MB default
        this.grpcMaxReceiveMessageSize = grpcMaxReceiveMessageSize ?? 4 * 1024 * 1024; //4 MB default
        this.kafkaSecurityConfigProvider = kafkaSecurityConfigProvider;
        this.streamingApiConfiguration = this.ValidateStreamApiConfiguration(streamingApiConfiguration);
    }

    private IStreamingApiConfiguration ValidateStreamApiConfiguration(IStreamingApiConfiguration validatingStreamingApiConfiguration)
    {
        var batchingSizesBytes = this.streamingApiConfiguration.BatchingSizesKb * 1024;
        if (batchingSizesBytes <= this.grpcMaxSendMessageSize &&
            batchingSizesBytes <= this.grpcMaxReceiveMessageSize)
        {
            return validatingStreamingApiConfiguration;
        }

        this.logger?.Warning(
            $"batching size bigger than gRPC max message size which can lead to message size exceeded exception: {batchingSizesBytes} > {this.grpcMaxSendMessageSize} (send), {this.grpcMaxReceiveMessageSize} (receive)");
        var batchingSizesKb = Math.Min(
            this.grpcMaxSendMessageSize / 1024,
            this.grpcMaxReceiveMessageSize / 1024);

        this.logger?.Info($"batching size reduced to gRPC max message size: {batchingSizesKb} KB");

        return new StreamingApiConfiguration(
            validatingStreamingApiConfiguration.StreamCreationStrategy,
            validatingStreamingApiConfiguration.BrokerUrl,
            validatingStreamingApiConfiguration.PartitionMappings,
            validatingStreamingApiConfiguration.StreamApiPort,
            validatingStreamingApiConfiguration.IntegrateSessionManagement,
            validatingStreamingApiConfiguration.IntegrateDataFormatManagement,
            validatingStreamingApiConfiguration.UseRemoteKeyGenerator,
            validatingStreamingApiConfiguration.RemoteKeyGeneratorServiceAddress,
            validatingStreamingApiConfiguration.BatchingResponses,
            validatingStreamingApiConfiguration.InitialisationTimeoutSeconds,
            validatingStreamingApiConfiguration.TerminationTimeoutSeconds,
            validatingStreamingApiConfiguration.Domain,
            batchingSizesKb,
            validatingStreamingApiConfiguration.BatchingTimeMs,
            validatingStreamingApiConfiguration.EnableGrpcReflection,
            validatingStreamingApiConfiguration.KafkaBrokerPublishingConfigFilePath,
            validatingStreamingApiConfiguration.KafkaBrokerConsumingConfigFilePath,
            validatingStreamingApiConfiguration.KafkaBrokerConfigWhitelistFilePath,
            validatingStreamingApiConfiguration.Security,
            validatingStreamingApiConfiguration.EnableRouterPublishMetrics,
            validatingStreamingApiConfiguration.EnableRouterConsumeMetrics,
            validatingStreamingApiConfiguration.StartupRouteTimeoutSeconds);
    }

    public void Dispose()
    {
        this.Dispose(true);
        GC.SuppressFinalize(this);
    }

    private void Dispose(bool disposing)
    {
        if (this.disposed)
        {
            return;
        }

        if (disposing)
        {
            this.Stop().Wait();
        }

        this.disposed = true;
    }

    public object? GetService(Type serviceType)
    {
        return this.webApp?.Services.GetService(serviceType);
    }

    public Task Start()
    {
        var cancellationToken = this.cancellationTokenSourceProvider.Provide().Token;
        return this.StartInternal(cancellationToken).ContinueWith(
            tsk => tsk.IsCompletedSuccessfully && this.webApp?.Urls.Count == ExpectedUrlCount
                ? Task.CompletedTask
                : throw tsk.Exception ?? new Exception("Start server failed"),
            cancellationToken);
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        return this.StartInternal(cancellationToken);
    }

    public Task Stop()
    {
        if (this.routeSubscriberRepository != null)
        {
            foreach (var kafkaRouteSubscriber in this.routeSubscriberRepository.GetAll())
            {
                kafkaRouteSubscriber.Unsubscribe();
            }
        }

        if (this.routerRepository != null)
        {
            foreach (var kafkaRouter in this.routerRepository.GetAll())
            {
                kafkaRouter.ShutDown();
            }
        }

        this.cancellationTokenSourceProvider.Provide().Cancel();

        var webAppCopy = this.webApp;
        this.webApp = null;

        return webAppCopy?.DisposeAsync().AsTask() ?? Task.CompletedTask;
    }

    private async Task StartInternal(CancellationToken cancellationToken)
    {
        var builder = WebApplication.CreateBuilder();

        builder.WebHost.ConfigureKestrel(this.ConfigureListenOptions);

        builder.Services.AddGrpc(options =>
        {
            options.MaxReceiveMessageSize = this.grpcMaxReceiveMessageSize;
            options.MaxSendMessageSize = this.grpcMaxSendMessageSize;
        });

        if (this.streamingApiConfiguration.EnableGrpcReflection)
        {
            builder.Services.AddGrpcReflection();
            this.logger?.Info("gRPC Reflection Enabled.");
        }

        new ServiceConfigurator(
            this.streamingApiConfiguration,
            this.cancellationTokenSourceProvider,
            this.loggingDirectoryProvider,
            this.logger,
            this.kafkaSecurityConfigProvider).Configure(
            builder.Services,
            this.registerServices);

        this.webApp = builder.Build();

        this.webApp.MapGrpcService<PacketWriter>();
        this.webApp.MapGrpcService<PacketReader>();
        this.webApp.MapGrpcService<ConnectionManager>();
        this.webApp.MapGrpcService<DataFormatManager>();
        this.webApp.MapGrpcService<SessionManager>();
        this.webApp.MapGet(
            "/",
            () =>
                "Communication with this gRPC endpoint must be made through a Stream API client.");

        if (this.streamingApiConfiguration.EnableGrpcReflection)
        {
            this.webApp.MapGrpcReflectionService();
            this.logger?.Info("gRPC Reflection Mapped.");
        }

        var loggerService = this.webApp.Services.GetService<ILogger>();
        this.routerRepository = this.webApp.Services.GetService<IRouteReadingWritingComponentRepository<KafkaRouter>>();
        this.routeSubscriberRepository = this.webApp.Services.GetService<IRouteReadingWritingComponentRepository<KafkaRouteSubscriber>>();
        var kafkaAvailable = false;
        while (!kafkaAvailable &&
               !cancellationToken.IsCancellationRequested)
        {
            if (this.kafkaBrokerAvailabilityChecker.Check(this.streamingApiConfiguration.BrokerUrl, loggerService))
            {
                kafkaAvailable = true;
                continue;
            }

            loggerService?.Error("Kafka is not available will retry in 5 seconds");
            await Task.Delay(TimeSpan.FromSeconds(5), CancellationToken.None).WaitAsync(CancellationToken.None);
        }

        if (!kafkaAvailable)
        {
            loggerService?.Error("Kafka is not available, stopping the server start up");
            return;
        }

        if (this.streamingApiConfiguration.IntegrateDataFormatManagement)
        {
            this.webApp.Services.GetService<IDataFormatInfoService>()?.Start();
        }

        if (!this.streamingApiConfiguration.IntegrateSessionManagement)
        {
            await this.webApp.StartAsync(cancellationToken);
            return;
        }

        this.webApp.Services.GetService<ISessionInfoService>()?.Start();
        this.webApp.Services.GetService<ISessionNotificationManagerService>()?.Start();

        await this.webApp.StartAsync(cancellationToken);
    }

    private void ConfigureListenOptions(KestrelServerOptions options)
    {
        options.ListenAnyIP(
            this.streamingApiConfiguration.StreamApiPort,
            listenOption =>
            {
                listenOption.Protocols = HttpProtocols.Http2;
            });
    }
}
