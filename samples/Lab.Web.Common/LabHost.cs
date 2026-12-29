using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.FileProviders;

namespace Lab.Messaging.Web;

/// <summary>Arranque comum às duas aplicações: segurança, páginas e API.</summary>
public static class LabHost
{
    public static void Run(string[] args, string url, Func<IConfiguration, ILabBroker> broker,
        Func<IConfiguration, NativeLab> native, Func<IConfiguration, ILabPlatform> platform)
    {
        // A raiz é a pasta da aplicação, para o appsettings.json ser encontrado de qualquer sítio.
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { Args = args, ContentRootPath = AppContext.BaseDirectory });

        // O mesmo executável serve de consumidor à parte (ver Worker).
        if (builder.Configuration["worker"] == "true")
        {
            Worker.RunAsync(builder.Configuration, broker(builder.Configuration), platform(builder.Configuration)).GetAwaiter().GetResult();
            return;
        }

        builder.WebHost.UseUrls(url);
        builder.Services.AddSingleton(_ => broker(builder.Configuration));
        builder.Services.AddSingleton(_ => native(builder.Configuration));
        builder.Services.AddSingleton<Hub>();
        builder.Services.AddSingleton<Scenarios>();
        builder.Services.AddSingleton(_ => platform(builder.Configuration));
        builder.Services.AddSingleton<LabSession>();

        var app = builder.Build();

        // Ouvir só em localhost não chega: um site aberto no browser também consegue enviar pedidos para aqui.
        app.Use(async (context, next) =>
        {
            var request = context.Request;
            var origin = request.Headers.Origin.ToString();
            var localHost = request.Host.Host is "localhost" or "127.0.0.1";
            var foreign = !HttpMethods.IsGet(request.Method) && origin.Length > 0 && origin != $"{request.Scheme}://{request.Host}";
            if (!localHost || foreign)
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                return;
            }

            await next();
        });

        var files = new ManifestEmbeddedFileProvider(typeof(LabHost).Assembly, "wwwroot");
        // Sem cache: depois de atualizar o código, o browser não pode misturar ficheiros antigos com novos.
        app.Use((context, next) =>
        {
            context.Response.Headers.CacheControl = "no-store";
            return next();
        });
        app.UseDefaultFiles(new DefaultFilesOptions { FileProvider = files });
        app.UseStaticFiles(new StaticFileOptions { FileProvider = files });

        // Uma ação de cada vez: mudar de ambiente ou repor não se cruza com publicar ou juntar instâncias.
        var actions = new SemaphoreSlim(1, 1);
        async Task<IResult> Do(Func<Task> action)
        {
            await actions.WaitAsync();
            try
            {
                await action();
                return Results.Ok();
            }
            catch (Exception ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
            finally
            {
                actions.Release();
            }
        }

        var api = app.MapGroup("/api");
        api.MapGet("/state", (Scenarios r, ILabBroker b) => new { Broker = b.Name, b.Environments, Run = r.State() });
        api.MapGet("/results", () => new { Kafka = ResultStore.Load("Kafka"), Pulsar = ResultStore.Load("Pulsar") });
        api.MapPost("/env/{env}", (string env, Scenarios r) => Do(() => r.SetEnvAsync(env)));
        api.MapPost("/run/{id}", (string id, Scenarios r) => Do(() => r.StartAsync(id)));
        api.MapPost("/stop", (Scenarios r) => Do(r.StopAsync));
        api.MapPost("/clean", (Scenarios r) => Do(r.CleanAsync));
        api.MapPost("/manual/{action}", (string action, string? name, Scenarios r) => Do(() => r.ManualAsync(action, name)));

        api.MapGet("/lab", (LabSession lab) => lab.State());
        api.MapGet("/lab/code", () => CodeSnippets.All());
        api.MapPost("/lab/{action}", (string action, string? name, string? mode, int? n, LabSession lab)
            => Do(() => lab.DoAsync(action, name, mode, n ?? 0)));

        Console.WriteLine($"Laboratório {app.Services.GetRequiredService<ILabBroker>().Name}: {url}  (Ctrl+C para sair)");
        app.Lifetime.ApplicationStopping.Register(() => app.Services.GetRequiredService<Hub>().DisposeAsync().AsTask().Wait());
        app.Lifetime.ApplicationStopping.Register(() => app.Services.GetRequiredService<LabSession>().DisposeAsync().AsTask().Wait());
        app.Run();
    }
}
