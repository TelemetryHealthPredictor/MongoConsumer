using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using MongoConsumer.Config;
using MongoLib;
using MongoLib.Documents;
using ParameterDataLib;

namespace MongoConsumer.Build
{
    /// <summary>
    /// Live topic: plain <see cref="TelemetryFrame"/>s. Live flights are stored with isNormal = true (for now).
    /// </summary>
    internal sealed class LiveConsumerService : KafkaConsumerService
    {
        public LiveConsumerService(ITelemetryWriter writer, IOptions<KafkaConsumerConfig> options, IHostApplicationLifetime lifetime)
            : base
            (
                writer,
                FlightSource.Live,
                lifetime,
                options.Value.BootstrapServers,
                options.Value.GroupId,
                options.Value.TopicName,
                // Old live frames don't matter; start from new ones
                AutoOffsetReset.Latest
            )
        {
        }

        protected override (TelemetryFrame? Frame, bool IsNormal) Parse(string json)
        {
            return (JsonSerializer.Deserialize<TelemetryFrame>(json), true);
        }
    }
}
