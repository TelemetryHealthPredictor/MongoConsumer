using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using MongoConsumer.Config;
using MongoLib;
using MongoLib.Documents;
using ParameterDataLib;
using ParameterDataLib.Enums;

namespace MongoConsumer.Build
{
    /// <summary>
    /// Import topic: <see cref="ImportTelemetryFrame"/>s, whose validity was set per upload.
    /// </summary>
    internal sealed class ImportConsumerService : KafkaConsumerService
    {
        public ImportConsumerService(ITelemetryWriter writer, IOptions<KafkaConsumerConfig> options, IHostApplicationLifetime lifetime)
            : base
            (
                writer,
                FlightSource.Import,
                lifetime,
                options.Value.BootstrapServers,
                options.Value.ImportGroupId,
                options.Value.ImportTopicName,
                // A new consumer group must still read imports sent before it first started
                AutoOffsetReset.Earliest
            )
        {
        }

        protected override (TelemetryFrame? Frame, FlightValidity Validity) Parse(string json)
        {
            ImportTelemetryFrame? message = JsonSerializer.Deserialize<ImportTelemetryFrame>(json);

            return message is null ? (null, FlightValidity.Unknown) : (message.Frame, message.Validity);
        }
    }
}
