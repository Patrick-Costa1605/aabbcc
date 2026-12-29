using Lab.Messaging.Web;

LabHost.Run(args, "http://localhost:5091",
    config => new PulsarLab(config),
    config => new PulsarNative(config),
    config => new PulsarPlatform(config));
