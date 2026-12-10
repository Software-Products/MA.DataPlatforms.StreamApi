// <copyright file="ServerStarter.cs" company="Motion Applied Ltd.">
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

using System.Diagnostics.CodeAnalysis;

using MA.Streaming.Core;
using MA.Streaming.Core.Configs;
using MA.Streaming.Core.Routing;

using Microsoft.Extensions.Configuration;

using Serilog;

namespace MA.Streaming.Proto.ServerComponent.Host;

[ExcludeFromCodeCoverage] // This class is responsible for starting the Stream API server. It ensures that the server is only started once and handles the configuration and logging setup.
internal static class ServerStarter
{
    private static readonly object HandleRequestLock = new();

    private static StreamingApiConfiguration? startedConfiguration;

    public static bool IsStarted { get; private set; }

    public static StreamingApiConfiguration? Start()
    {
        try
        {
            lock (HandleRequestLock)
            {
                if (IsStarted)
                {
                    return startedConfiguration;
                }

                var configuration = new ConfigurationBuilder()
                    .SetBasePath(Directory.GetCurrentDirectory())
                    .AddJsonFile(AppDefinition.StreamApiConfigFilePath, optional: false, reloadOnChange: true)
                    .AddEnvironmentVariables()
                    .Build();

                var serilogLogger = new LoggerConfiguration()
                    .ReadFrom.Configuration(configuration)
                    .Enrich.FromLogContext()
                    .Enrich.WithProperty("Application", "StreamAPI")
                    .CreateLogger();

                Log.Logger = serilogLogger;

                var logger = new SerilogLoggerAdapter(serilogLogger);

                logger.Info("Starting Stream API Server...");
                var streamApiSection = configuration.GetSection("StreamApiConfig");
                var hostConfig = streamApiSection.Get<StreamingApiConfiguration>();
                var grpConfiguration = configuration.GetSection("GrpcConfig").Get<GrpcConfiguration>();

                if (hostConfig == null)
                {
                    Console.WriteLine("invalid config file. app will exit");
                    return null;
                }

                // Security section is resolved from IConfiguration — environment variables
                // (StreamApiConfig__Security__*) are layered on top of AppConfig.json.
                var streamApiConfig = new StreamingApiConfiguration(
                    hostConfig.StreamCreationStrategy,
                    hostConfig.BrokerUrl,
                    hostConfig.PartitionMappings,
                    hostConfig.StreamApiPort,
                    hostConfig.IntegrateSessionManagement,
                    hostConfig.IntegrateDataFormatManagement,
                    hostConfig.UseRemoteKeyGenerator,
                    hostConfig.RemoteKeyGeneratorServiceAddress,
                    hostConfig.BatchingResponses,
                    hostConfig.InitialisationTimeoutSeconds,
                    hostConfig.TerminationTimeoutSeconds,
                    hostConfig.Domain,
                    hostConfig.BatchingSizesKb,
                    hostConfig.BatchingTimeMs,
                    hostConfig.EnableGrpcReflection,
                    hostConfig.KafkaBrokerPublishingConfigFilePath,
                    hostConfig.KafkaBrokerConsumingConfigFilePath,
                    hostConfig.KafkaBrokerConfigWhitelistFilePath,
                    hostConfig.Security,
                    hostConfig.EnableRouterPublishMetrics,
                    hostConfig.EnableRouterConsumeMetrics,
                    hostConfig.StartupRouteTimeoutSeconds);

                var securityConfigProvider = new ConfigurationBasedKafkaSecurityConfigProvider(streamApiConfig);

                var cancellationTokenSourceProvider = new CancellationTokenSourceProvider();
                var server = new Server(
                    streamApiConfig,
                    cancellationTokenSourceProvider,
                    new KafkaBrokerAvailabilityChecker(securityConfigProvider),
                    new LoggingDirectoryProvider(""),
                    logger: logger,
                    grpcMaxReceiveMessageSize: grpConfiguration?.MaxReceiveMessageSize,
                    grpcMaxSendMessageSize: grpConfiguration?.MaxReceiveMessageSize,
                    kafkaSecurityConfigProvider: securityConfigProvider);

                _ = Task.Run(
                    async () =>
                    {
                        try
                        {
                            await server.Start();
                        }
                        catch (Exception ex)
                        {
                            Console.WriteLine(ex.ToString());
                            Environment.Exit(-1);
                        }
                    },
                    cancellationTokenSourceProvider.Provide().Token);

                Console.WriteLine($"Stream Api Server Started on port {streamApiConfig.StreamApiPort}...");
                startedConfiguration = streamApiConfig;
                IsStarted = true;
                return streamApiConfig;
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine(ex.ToString());
            throw;
        }
    }
}
