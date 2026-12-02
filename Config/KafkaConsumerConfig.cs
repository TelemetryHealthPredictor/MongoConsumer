namespace MongoConsumer.Config
{
    public class KafkaConsumerConfig
    {
        public string BootstrapServers { get; set; } = string.Empty;

        // Live topic (telemetry-topic)
        public string GroupId { get; set; } = string.Empty;
        public string TopicName { get; set; } = string.Empty;

        // Import topic (telemetry-import)
        public string ImportGroupId { get; set; } = string.Empty;
        public string ImportTopicName { get; set; } = string.Empty;
    }
}
