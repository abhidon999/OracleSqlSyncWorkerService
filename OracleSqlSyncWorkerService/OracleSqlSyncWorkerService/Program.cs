using OracleSqlSyncWorkerService;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Serilog;
using Serilog.Events;

var builder = Host.CreateApplicationBuilder(args);

// Load configuration
builder.Configuration.AddJsonFile("appsettings.json", optional: false, reloadOnChange: true);

// Get log path from config (or default)
var logFile = builder.Configuration["Logging:FilePath"] ?? "logs/log-.txt";

// Configure Serilog properly
Log.Logger = new LoggerConfiguration()
    .MinimumLevel.Debug()
    .WriteTo.Console()
    .WriteTo.File(logFile, rollingInterval: RollingInterval.Day)
    .CreateLogger();

// Replace default logging with Serilog
builder.Logging.ClearProviders();
builder.Logging.AddSerilog(Log.Logger);

// Register worker
builder.Services.AddHostedService<Worker>();

await builder.Build().RunAsync();
