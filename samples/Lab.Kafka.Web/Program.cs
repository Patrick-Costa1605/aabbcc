using Lab.Messaging.Web;

LabHost.Run(args, "http://localhost:5090",
    config => new KafkaLab(config),
    config => new KafkaNative(config),
    config => new KafkaPlatform(config));
