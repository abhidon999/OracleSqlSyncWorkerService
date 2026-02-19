using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OracleSqlSyncWorkerService;
using System;
using System.Threading;
using System.Threading.Tasks;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _config;
    private bool _isRunning = false;

    public Worker(ILogger<Worker> logger, IConfiguration config)
    {
        _logger = logger;
        _config = config;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        int intervalMinutes = _config.GetValue<int>("SyncSettings:SyncIntervalMinutes");

        _logger.LogInformation("Worker Service Started");
        Console.WriteLine("Worker Service Started");

        while (!stoppingToken.IsCancellationRequested)
        {
            if (!_isRunning)
            {
                try
                {
                    _isRunning = true;
                    _logger.LogInformation("Sync Started at {time}", DateTimeOffset.Now);

                    //string sqlConn = _config.GetConnectionString("SqlServer");
                    //string oracleConn = _config.GetConnectionString("Oracle");
                    string encryptedSql = _config.GetConnectionString("SqlServer");
                    string encryptedOracle = _config.GetConnectionString("Oracle");

                    string sqlConn = ConnectionStringProtector.Decrypt(encryptedSql);
                    string oracleConn = ConnectionStringProtector.Decrypt(encryptedOracle);


                    int maxRetries = _config.GetValue<int>("SyncSettings:MaxRetryCount");
                    int delaySeconds = _config.GetValue<int>("SyncSettings:RetryDelaySeconds");

                    SyncService sync = new SyncService(sqlConn, oracleConn, _logger);

                    await sync.ExecuteWithRetry(async () =>
                    {
                        await sync.SyncOracleToSqlAsync();
                        //await sync.SyncSqlToOracleAsync();
                    }, maxRetries, delaySeconds);

                    _logger.LogInformation("Sync Completed at {time}", DateTimeOffset.Now);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Fatal error during sync");
                }
                finally
                {
                    _isRunning = false;
                }
            }

            await Task.Delay(TimeSpan.FromMinutes(intervalMinutes), stoppingToken);
        }
    }
}

