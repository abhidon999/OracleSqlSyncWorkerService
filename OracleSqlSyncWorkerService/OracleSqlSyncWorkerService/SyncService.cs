using Oracle.ManagedDataAccess.Client;
using Microsoft.Data.SqlClient;
using System.Data;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Polly;
using Polly.Retry;
using System;

namespace OracleSqlSyncWorkerService
{
    public class SyncService
    {
        private readonly string _sqlConnStr;
        private readonly string _oracleConnStr;
        private readonly ILogger _logger;

        public SyncService(string sqlConnStr, string oracleConnStr, ILogger logger)
        {
            _sqlConnStr = sqlConnStr;
            _oracleConnStr = oracleConnStr;
            _logger = logger;
        }

 

        public async Task ExecuteWithRetry(Func<Task> action, int maxRetries, int delaySeconds)
        {
            AsyncRetryPolicy retryPolicy = Policy
                .Handle<SqlException>()
                .Or<OracleException>()
                .WaitAndRetryAsync(maxRetries, retryAttempt => TimeSpan.FromSeconds(delaySeconds),
                    (exception, timeSpan, retryCount, context) =>
                    {
                        _logger.LogWarning(exception, "Retry {retryCount} after {timeSpan} due to error", retryCount, timeSpan);
                    });

            await retryPolicy.ExecuteAsync(action);
        }

        // ===============================
        // ORACLE → SQL SERVER
        // ===============================
        public async Task SyncOracleToSqlAsync()
        {
        //DateTime lastSync = await GetLastSyncTimeFromSql();
        using var oracleConn = new OracleConnection(_oracleConnStr);
            Console.WriteLine(oracleConn);
        await oracleConn.OpenAsync();
            var userCmd = new OracleCommand("SELECT USER FROM DUAL", oracleConn);
            var currentUser = await userCmd.ExecuteScalarAsync();
            Console.WriteLine($"Connected Oracle User: {currentUser}");

            string query = @"
    SELECT AUTOID,
           COILNO,
           PASSNO,
           EXTTHK,
           PASREDC,
           TOTREDC,
           ENTTEN,
           EXTTEN,
           RFORCE,
           MILLPOW,
           MILLSPD,
           PASTIME,
           TOTTIME,
           STRLEN,
           STARTTIME,
           STOPTIME,
           RUNTIME,
           MAXMILLSPD,
           MAXENTEN,
           MAXEXTEN,
           MAXRFORCE,
           MAXMILLPOW,
           MAXCURRUPR,
           MAXCURRLWR,
           MAXBENDPOS,
           MAXEMULFLOW,
           MAXAIRPRESS,
           MAXTANKTEMP,
           AVGEXTTHK,
           AVGTHKDEV,
           AVGMILLSPD,
           AVGENTEN,
           AVGEXTEN,
           AVGRFORCE,
           AVGMILLPOW,
           AVGCURRUPR,
           AVGCURRLWR,
           AVGBENDPOS,
           AVGEMULFLOW,
           AVGAIRPRESS,
           AVGTANKTEMP,
           TOTPOWER,
           SPMMODE,
           ELONG,
           ANTICRIMP,
           BILLY,
           MAXRSFOS,
           MAXRSFDS,
           MAXDRF,
           AVGRSFOS,
           AVGRSFDS,
           AVGDRF
    FROM ROLLINGPLAN
    ";


            using var cmd = new OracleCommand(query, oracleConn);
        //cmd.Parameters.Add(":LastSyncTime", lastSync);

        using var reader = await cmd.ExecuteReaderAsync();
        DataTable dt = new DataTable();
        dt.Load(reader);

        await MergeIntoSql(dt);
        await UpdateLastSyncTimeSql(DateTime.Now);
    }
        


        // ===============================
        // SQL SERVER → ORACLE
        // ===============================
        /*public async Task SyncSqlToOracleAsync()
        {
            DateTime lastSync = await GetLastSyncTimeFromOracle();
            using var sqlConn = new SqlConnection(_sqlConnStr);
            await sqlConn.OpenAsync();

            string query = @"
                SELECT [AUTOID]
                ,[COILNO]
                ,[PASSNO]
                ,[EXTTHK]
                ,[PASREDC]
                ,[TOTREDC]
                ,[ENTTEN]
                ,[EXTTEN]
                ,[RFORCE]
                ,[MILLPOW]
                ,[MILLSPD]
                ,[PASTIME]
                ,[TOTTIME]
                ,[STRLEN]
                ,[STARTTIME]
                ,[STOPTIME]
                ,[RUNTIME]
                ,[MAXMILLSPD]
                ,[MAXENTEN]
                ,[MAXEXTEN]
                ,[MAXRFORCE]
                ,[MAXMILLPOW]
                ,[MAXCURRUPR]
                ,[MAXCURRLWR]
                ,[MAXBENDPOS]
                ,[MAXEMULFLOW]
                ,[MAXAIRPRESS]
                ,[MAXTANKTEMP]
                ,[AVGEXTTHK]
                ,[AVGTHKDEV]
                ,[AVGMILLSPD]
                ,[AVGENTEN]
                ,[AVGEXTEN]
                ,[AVGRFORCE]
                ,[AVGMILLPOW]
                ,[AVGCURRUPR]
                ,[AVGCURRLWR]
                ,[AVGBENDPOS]
                ,[AVGEMULFLOW]
                ,[AVGAIRPRESS]
                ,[AVGTANKTEMP]
                ,[TOTPOWER]
                ,[SPMMODE]
                ,[ELONG]
                ,[ANTICRIMP]
                ,[BILLY]
                ,[MAXRSFOS]
                ,[MAXRSFDS]
                ,[MAXDRF]
                ,[AVGRSFOS]
                ,[AVGRSFDS]
                ,[AVGDRF]
  FROM [AMMS_TEST].[dbo].[ROLLINGPLAN]
            ";

            using var cmd = new SqlCommand(query, sqlConn);
            cmd.Parameters.AddWithValue("@LastSyncTime", lastSync);

            using var reader = await cmd.ExecuteReaderAsync();
            DataTable dt = new DataTable();
            dt.Load(reader);

            //await MergeIntoOracle(dt);
            await UpdateLastSyncTimeOracle(DateTime.Now);
        }*/

        // ===============================
        // SQL MERGE
        // ===============================
        private async Task MergeIntoSql(DataTable dt)
        {
            using var sqlConn = new SqlConnection(_sqlConnStr);
            await sqlConn.OpenAsync();

            Console.WriteLine("For Each loop started at line 208");
            foreach (DataRow row in dt.Rows)
            {
                
                string merge = @"
            MERGE [AMMS].[dbo].[ROLLINGPLAN_TEST] AS target
USING (SELECT @AUTOID AS AUTOID) AS source
ON target.AUTOID = source.AUTOID

WHEN MATCHED THEN
    UPDATE SET
        COILNO          = @COILNO,
        PASSNO          = @PASSNO,
        EXTTHK          = @EXTTHK,
        PASREDC         = @PASREDC,
        TOTREDC         = @TOTREDC,
        ENTTEN          = @ENTTEN,
        EXTTEN          = @EXTTEN,
        RFORCE          = @RFORCE,
        MILLPOW         = @MILLPOW,
        MILLSPD         = @MILLSPD,
        PASTIME         = @PASTIME,
        TOTTIME         = @TOTTIME,
        STRLEN          = @STRLEN,
        STARTTIME       = @STARTTIME,
        STOPTIME        = @STOPTIME,
        RUNTIME         = @RUNTIME,
        MAXMILLSPD      = @MAXMILLSPD,
        MAXENTEN        = @MAXENTEN,
        MAXEXTEN        = @MAXEXTEN,
        MAXRFORCE       = @MAXRFORCE,
        MAXMILLPOW      = @MAXMILLPOW,
        MAXCURRUPR      = @MAXCURRUPR,
        MAXCURRLWR      = @MAXCURRLWR,
        MAXBENDPOS      = @MAXBENDPOS,
        MAXEMULFLOW     = @MAXEMULFLOW,
        MAXAIRPRESS     = @MAXAIRPRESS,
        MAXTANKTEMP     = @MAXTANKTEMP,
        AVGEXTTHK       = @AVGEXTTHK,
        AVGTHKDEV       = @AVGTHKDEV,
        AVGMILLSPD      = @AVGMILLSPD,
        AVGENTEN        = @AVGENTEN,
        AVGEXTEN        = @AVGEXTEN,
        AVGRFORCE       = @AVGRFORCE,
        AVGMILLPOW      = @AVGMILLPOW,
        AVGCURRUPR      = @AVGCURRUPR,
        AVGCURRLWR      = @AVGCURRLWR,
        AVGBENDPOS      = @AVGBENDPOS,
        AVGEMULFLOW     = @AVGEMULFLOW,
        AVGAIRPRESS     = @AVGAIRPRESS,
        AVGTANKTEMP     = @AVGTANKTEMP,
        TOTPOWER        = @TOTPOWER,
        SPMMODE         = @SPMMODE,
        ELONG           = @ELONG,
        ANTICRIMP       = @ANTICRIMP,
        BILLY           = @BILLY,
        MAXRSFOS        = @MAXRSFOS,
        MAXRSFDS        = @MAXRSFDS,
        MAXDRF          = @MAXDRF,
        AVGRSFOS        = @AVGRSFOS,
        AVGRSFDS        = @AVGRSFDS,
        AVGDRF          = @AVGDRF,
        LastModified    = GETDATE()

WHEN NOT MATCHED THEN
    INSERT (
        
        COILNO,
        PASSNO,
        EXTTHK,
        PASREDC,
        TOTREDC,
        ENTTEN,
        EXTTEN,
        RFORCE,
        MILLPOW,
        MILLSPD,
        PASTIME,
        TOTTIME,
        STRLEN,
        STARTTIME,
        STOPTIME,
        RUNTIME,
        MAXMILLSPD,
        MAXENTEN,
        MAXEXTEN,
        MAXRFORCE,
        MAXMILLPOW,
        MAXCURRUPR,
        MAXCURRLWR,
        MAXBENDPOS,
        MAXEMULFLOW,
        MAXAIRPRESS,
        MAXTANKTEMP,
        AVGEXTTHK,
        AVGTHKDEV,
        AVGMILLSPD,
        AVGENTEN,
        AVGEXTEN,
        AVGRFORCE,
        AVGMILLPOW,
        AVGCURRUPR,
        AVGCURRLWR,
        AVGBENDPOS,
        AVGEMULFLOW,
        AVGAIRPRESS,
        AVGTANKTEMP,
        TOTPOWER,
        SPMMODE,
        ELONG,
        ANTICRIMP,
        BILLY,
        MAXRSFOS,
        MAXRSFDS,
        MAXDRF,
        AVGRSFOS,
        AVGRSFDS,
        AVGDRF,
        LastModified
    )
    VALUES (
        
        @COILNO,
        @PASSNO,
        @EXTTHK,
        @PASREDC,
        @TOTREDC,
        @ENTTEN,
        @EXTTEN,
        @RFORCE,
        @MILLPOW,
        @MILLSPD,
        @PASTIME,
        @TOTTIME,
        @STRLEN,
        @STARTTIME,
        @STOPTIME,
        @RUNTIME,
        @MAXMILLSPD,
        @MAXENTEN,
        @MAXEXTEN,
        @MAXRFORCE,
        @MAXMILLPOW,
        @MAXCURRUPR,
        @MAXCURRLWR,
        @MAXBENDPOS,
        @MAXEMULFLOW,
        @MAXAIRPRESS,
        @MAXTANKTEMP,
        @AVGEXTTHK,
        @AVGTHKDEV,
        @AVGMILLSPD,
        @AVGENTEN,
        @AVGEXTEN,
        @AVGRFORCE,
        @AVGMILLPOW,
        @AVGCURRUPR,
        @AVGCURRLWR,
        @AVGBENDPOS,
        @AVGEMULFLOW,
        @AVGAIRPRESS,
        @AVGTANKTEMP,
        @TOTPOWER,
        @SPMMODE,
        @ELONG,
        @ANTICRIMP,
        @BILLY,
        @MAXRSFOS,
        @MAXRSFDS,
        @MAXDRF,
        @AVGRSFOS,
        @AVGRSFDS,
        @AVGDRF,
        GETDATE()
    );
";
                Console.WriteLine(merge);

                Console.WriteLine("For Each loop ended at line 289");

                using var cmd = new SqlCommand(merge, sqlConn);

                cmd.Parameters.AddWithValue("@AUTOID", row["AUTOID"]);
                cmd.Parameters.AddWithValue("@COILNO", row["COILNO"]);
                cmd.Parameters.AddWithValue("@PASSNO", row["PASSNO"]);
                cmd.Parameters.AddWithValue("@EXTTHK", row["EXTTHK"]);
                cmd.Parameters.AddWithValue("@PASREDC", row["PASREDC"]);
                cmd.Parameters.AddWithValue("@TOTREDC", row["TOTREDC"]);
                cmd.Parameters.AddWithValue("@ENTTEN", row["ENTTEN"]);
                cmd.Parameters.AddWithValue("@EXTTEN", row["EXTTEN"]);
                cmd.Parameters.AddWithValue("@RFORCE", row["RFORCE"]);
                cmd.Parameters.AddWithValue("@MILLPOW", row["MILLPOW"]);
                cmd.Parameters.AddWithValue("@MILLSPD", row["MILLSPD"]);
                cmd.Parameters.AddWithValue("@PASTIME", row["PASTIME"]);
                cmd.Parameters.AddWithValue("@TOTTIME", row["TOTTIME"]);
                cmd.Parameters.AddWithValue("@STRLEN", row["STRLEN"]);
                cmd.Parameters.AddWithValue("@STARTTIME", row["STARTTIME"]);
                cmd.Parameters.AddWithValue("@STOPTIME", row["STOPTIME"]);
                cmd.Parameters.AddWithValue("@RUNTIME", row["RUNTIME"]);
                cmd.Parameters.AddWithValue("@MAXMILLSPD", row["MAXMILLSPD"]);
                cmd.Parameters.AddWithValue("@MAXENTEN", row["MAXENTEN"]);
                cmd.Parameters.AddWithValue("@MAXEXTEN", row["MAXEXTEN"]);
                cmd.Parameters.AddWithValue("@MAXRFORCE", row["MAXRFORCE"]);
                cmd.Parameters.AddWithValue("@MAXMILLPOW", row["MAXMILLPOW"]);
                cmd.Parameters.AddWithValue("@MAXCURRUPR", row["MAXCURRUPR"]);
                cmd.Parameters.AddWithValue("@MAXCURRLWR", row["MAXCURRLWR"]);
                cmd.Parameters.AddWithValue("@MAXBENDPOS", row["MAXBENDPOS"]);
                cmd.Parameters.AddWithValue("@MAXEMULFLOW", row["MAXEMULFLOW"]);
                cmd.Parameters.AddWithValue("@MAXAIRPRESS", row["MAXAIRPRESS"]);
                cmd.Parameters.AddWithValue("@MAXTANKTEMP", row["MAXTANKTEMP"]);
                cmd.Parameters.AddWithValue("@AVGEXTTHK", row["AVGEXTTHK"]);
                cmd.Parameters.AddWithValue("@AVGTHKDEV", row["AVGTHKDEV"]);
                cmd.Parameters.AddWithValue("@AVGMILLSPD", row["AVGMILLSPD"]);
                cmd.Parameters.AddWithValue("@AVGENTEN", row["AVGENTEN"]);
                cmd.Parameters.AddWithValue("@AVGEXTEN", row["AVGEXTEN"]);
                cmd.Parameters.AddWithValue("@AVGRFORCE", row["AVGRFORCE"]);
                cmd.Parameters.AddWithValue("@AVGMILLPOW", row["AVGMILLPOW"]);
                cmd.Parameters.AddWithValue("@AVGCURRUPR", row["AVGCURRUPR"]);
                cmd.Parameters.AddWithValue("@AVGCURRLWR", row["AVGCURRLWR"]);
                cmd.Parameters.AddWithValue("@AVGBENDPOS", row["AVGBENDPOS"]);
                cmd.Parameters.AddWithValue("@AVGEMULFLOW", row["AVGEMULFLOW"]);
                cmd.Parameters.AddWithValue("@AVGAIRPRESS", row["AVGAIRPRESS"]);
                cmd.Parameters.AddWithValue("@AVGTANKTEMP", row["AVGTANKTEMP"]);
                cmd.Parameters.AddWithValue("@TOTPOWER", row["TOTPOWER"]);
                cmd.Parameters.AddWithValue("@SPMMODE", row["SPMMODE"]);
                cmd.Parameters.AddWithValue("@ELONG", row["ELONG"]);
                cmd.Parameters.AddWithValue("@ANTICRIMP", row["ANTICRIMP"]);
                cmd.Parameters.AddWithValue("@BILLY", row["BILLY"]);
                cmd.Parameters.AddWithValue("@MAXRSFOS", row["MAXRSFOS"]);
                cmd.Parameters.AddWithValue("@MAXRSFDS", row["MAXRSFDS"]);
                cmd.Parameters.AddWithValue("@MAXDRF", row["MAXDRF"]);
                cmd.Parameters.AddWithValue("@AVGRSFOS", row["AVGRSFOS"]);
                cmd.Parameters.AddWithValue("@AVGRSFDS", row["AVGRSFDS"]);
                cmd.Parameters.AddWithValue("@AVGDRF", row["AVGDRF"]);
                Console.WriteLine("---- Parameters ----");

                foreach (SqlParameter p in cmd.Parameters)
                {
                    Console.WriteLine($"{p.ParameterName} = {p.Value}");
                    _logger.LogWarning($"{p.ParameterName} = {p.Value}");
                }

                await cmd.ExecuteNonQueryAsync();
            }
        }

        // ===============================
        // ORACLE MERGE
        // ===============================
        /*private async Task MergeIntoOracle(DataTable dt)
   {
       using var oracleConn = new OracleConnection(_oracleConnStr);
       await oracleConn.OpenAsync();

       foreach (DataRow row in dt.Rows)
       {
           string merge = @"
               MERGE INTO HR_EMPLOYEE target
               USING (SELECT :Id AS EMP_ID FROM dual) source
               ON (target.EMP_ID = source.EMP_ID)
               WHEN MATCHED AND target.LAST_MODIFIED < :LastModified THEN
                   UPDATE SET EMP_NAME=:FullName, SALARY_AMT=:Salary, JOIN_DATE=:DateOfJoin, LAST_MODIFIED=:LastModified
               WHEN NOT MATCHED THEN
                   INSERT (EMP_ID, EMP_NAME, SALARY_AMT, JOIN_DATE, LAST_MODIFIED)
                   VALUES (:Id, :FullName, :Salary, :DateOfJoin, :LastModified)";

           using var cmd = new OracleCommand(merge, oracleConn);
           cmd.Parameters.Add(":Id", row["Id"]);
           cmd.Parameters.Add(":FullName", row["FullName"]);
           cmd.Parameters.Add(":Salary", row["Salary"]);
           cmd.Parameters.Add(":DateOfJoin", row["DateOfJoin"]);
           cmd.Parameters.Add(":LastModified", row["LastModified"]);

           await cmd.ExecuteNonQueryAsync();
       }
   }*/



        // ===============================
        // GET / UPDATE LAST SYNC
        // ===============================
        private async Task<DateTime> GetLastSyncTimeFromSql()
        {
            using var sqlConn = new SqlConnection(_sqlConnStr);
            await sqlConn.OpenAsync();
            var cmd = new SqlCommand("SELECT LastSyncTime FROM SyncMetadata WHERE Id=1", sqlConn);
            return (DateTime)await cmd.ExecuteScalarAsync();
        }

        private async Task UpdateLastSyncTimeSql(DateTime time)
        {
            using var sqlConn = new SqlConnection(_sqlConnStr);
            await sqlConn.OpenAsync();
            var cmd = new SqlCommand("UPDATE SyncMetadata SET LastSyncTime=@time WHERE Id=1", sqlConn);
            cmd.Parameters.AddWithValue("@time", time);
            await cmd.ExecuteNonQueryAsync();
        }

        private async Task<DateTime> GetLastSyncTimeFromOracle()
        {
            using var oracleConn = new OracleConnection(_oracleConnStr);
            await oracleConn.OpenAsync();
            var cmd = new OracleCommand("SELECT LAST_SYNC_TIME FROM SYNC_METADATA WHERE ID=1", oracleConn);
            return Convert.ToDateTime(await cmd.ExecuteScalarAsync());
        }

        private async Task UpdateLastSyncTimeOracle(DateTime time)
        {
            using var oracleConn = new OracleConnection(_oracleConnStr);
            await oracleConn.OpenAsync();
            var cmd = new OracleCommand("UPDATE SYNC_METADATA SET LAST_SYNC_TIME=:time WHERE ID=1", oracleConn);
            cmd.Parameters.Add(":time", time);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}





