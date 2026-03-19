require("dotenv").config();
const cron = require("node-cron");
const { runBackup, pool } = require("./backup");

const CRON_SCHEDULE = process.env.CRON_SCHEDULE ?? "0 0 * * *";

if (!cron.validate(CRON_SCHEDULE)) {
  console.error(`[ERROR] Invalid cron expression: "${CRON_SCHEDULE}"`);
  process.exit(1);
}

console.log(`[INFO]  n8n Backup Scheduler started`);
console.log(`[INFO]  Schedule: "${CRON_SCHEDULE}" (daily at midnight)`);
console.log(`[INFO]  Running initial backup now to verify connection...\n`);

// Run immediately on startup
runBackup().then(() => {
  console.log("\n[INFO]  Scheduler is live. Next run: tomorrow at midnight.\n");
});

// Schedule recurring runs
cron.schedule(CRON_SCHEDULE, () => {
  console.log(`\n[INFO]  Cron triggered at ${new Date().toISOString()}`);
  runBackup();
});

// Graceful shutdown — close the Postgres pool
async function shutdown(signal) {
  console.log(`\n[INFO]  ${signal} received — closing DB pool and exiting`);
  await pool.end();
  process.exit(0);
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT",  () => shutdown("SIGINT"));