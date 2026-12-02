using BaselineBuilder.ICDHandling;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MongoConsumer.Config;
using MongoConsumer.DbCreation;
using MongoConsumer.Services;
using MongoLib;
using ThpUtils.Naming;

namespace MongoConsumer.Build
{
    public static class HostBuilderExtensions
    {
        public static void AddAppServices(this HostApplicationBuilder builder)
        {
            builder.Services.Configure<KafkaConsumerConfig>
                (builder.Configuration.GetSection(nameof(KafkaConsumerConfig)));

            builder.Services.AddMongoLib(builder.Configuration);

            builder.Services.AddNaming(builder.Configuration);

            builder.Services.AddSingleton<IcdDeserializer>();

            builder.Services.AddSingleton<FieldCatalogSeedProvider>();

            builder.Services.AddHostedService<InitHostedService>();

            // One consume loop per topic, each with its own BatchHandler
            builder.Services.AddHostedService<LiveConsumerService>();
            builder.Services.AddHostedService<ImportConsumerService>();
        }
    }
}
