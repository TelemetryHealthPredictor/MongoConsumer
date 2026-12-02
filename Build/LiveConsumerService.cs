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
    /// Live topic: plain <see cref="TelemetryFrame"/>s. Nobody has checked a live flight, so its validity is Unknown.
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

        protected override (TelemetryFrame? Frame, FlightValidity Validity) Parse(string json)
        {
            return (JsonSerializer.Deserialize<TelemetryFrame>(json), FlightValidity.Unknown);
        }
    }
}
