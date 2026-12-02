using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using MongoConsumer.Services;
using MongoLib;
using MongoLib.Documents;
using ParameterDataLib;
using ParameterDataLib.Enums;

namespace MongoConsumer.Build
{
    /// <summary>
    /// The consume loop shared by both topics: consume, parse, hand to this topic's own
    /// <see cref="BatchHandler"/>, store the offset. Subclasses choose the topic and the message shape.
    /// </summary>
    internal abstract class KafkaConsumerService : BackgroundService
    {
        private static readonly TimeSpan _retryDelay = TimeSpan.FromSeconds(2);

        private readonly BatchHandler _batchHandler;
        private readonly IHostApplicationLifetime _lifetime;

        private readonly string _bootstrapServers;
        private readonly string _groupId;
        private readonly string _topicName;
        private readonly AutoOffsetReset _offsetReset;

        protected KafkaConsumerService
        (
            ITelemetryWriter writer,
            FlightSource source,
            IHostApplicationLifetime lifetime,
            string bootstrapServers,
            string groupId,
            string topicName,
            AutoOffsetReset offsetReset
        )
        {
            _batchHandler = new BatchHandler(writer, source);
            _lifetime = lifetime;
            _bootstrapServers = bootstrapServers;
            _groupId = groupId;
            _topicName = topicName;
            _offsetReset = offsetReset;
        }

        /// <summary>Parses one Kafka message into its frame and the flight's validity.</summary>
        /// <exception cref="JsonException">The message isn't valid JSON for this topic.</exception>
        protected abstract (TelemetryFrame? Frame, FlightValidity Validity) Parse(string json);

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            return Task.Run(() => RunAsync(stoppingToken), stoppingToken);
        }

        private async Task RunAsync(CancellationToken ct)
        {
            ConsumerConfig consumerConfig = new()
            {
                BootstrapServers = _bootstrapServers,
                GroupId = _groupId,
                AutoOffsetReset = _offsetReset,
                EnableAutoOffsetStore = false
            };

            using IConsumer<string, string> consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();

            try
            {
                consumer.Subscribe(_topicName);

                while (!ct.IsCancellationRequested)
                {
                    ConsumeResult<string, string>? result;

                    try
                    {
                        result = consumer.Consume(ct);
                    }
                    catch (ConsumeException ex) when (!ex.Error.IsFatal)
                    {
                        Console.WriteLine($"Kafka consume error on {_topicName}: {ex.Error.Reason}");
                        Console.WriteLine(ex);
                        await Task.Delay(_retryDelay, ct);
                        continue;
                    }

                    if (result?.Message?.Value is null)
                    {
                        continue;
                    }

                    TelemetryFrame? frame;
                    FlightValidity validity;

                    try
                    {
                        (frame, validity) = Parse(result.Message.Value);
                    }
                    catch (JsonException ex)
                    {
                        Console.WriteLine($"Skipping malformed message at {result.TopicPartitionOffset}");
                        Console.WriteLine(ex);
                        consumer.StoreOffset(result);
                        continue;
                    }

                    if (frame?.Batch is null || frame.Batch.Length == 0)
                    {
                        Console.WriteLine($"Skipping empty message at {result.TopicPartitionOffset}");
                        consumer.StoreOffset(result);
                        continue;
                    }

                    await _batchHandler.ProcessAsync(frame, validity, ct);
                    consumer.StoreOffset(result);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Normal shutdown.
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Kafka consume loop on {_topicName} failed; stopping the application.");
                Console.WriteLine(ex);
                Environment.ExitCode = 1;
                _lifetime.StopApplication();
            }
            finally
            {
                await _batchHandler.FlushAsync(ct);

                consumer.Close();
            }
        }
    }
}
