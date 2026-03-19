require("dotenv").config();
const axios = require("axios");
const { Pool } = require("pg");

// ── Postgres pool via Supabase pooler connection string ───────────────────────
const pool = new Pool({
  connectionString: process.env.SUPABASE_URL,
  ssl:              { rejectUnauthorized: false },
  max:              3,
  idleTimeoutMillis: 30000,
});

// ── Helpers ──────────────────────────────────────────────────────────────────
function log(level, msg, extra = "") {
  const ts = new Date().toISOString();
  console.log(`[${ts}] [${level.toUpperCase()}] ${msg}${extra ? " — " + extra : ""}`);
}

function n8nClient() {
  return axios.create({
    baseURL: process.env.N8N_BASE_URL,
    headers: {
      "X-N8N-API-KEY": process.env.N8N_API_KEY,
      "Content-Type": "application/json",
    },
    timeout: 30_000,
  });
}

// ── DB setup ─────────────────────────────────────────────────────────────────
async function ensureTable() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS n8n_workflow_backups (
      id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      workflow_id   TEXT        NOT NULL UNIQUE,
      name          TEXT        NOT NULL,
      active        BOOLEAN     NOT NULL DEFAULT FALSE,
      tags          JSONB       NOT NULL DEFAULT '[]',
      workflow_json JSONB       NOT NULL,
      backed_up_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_n8n_backups_backed_up_at
      ON n8n_workflow_backups (backed_up_at DESC);
    CREATE INDEX IF NOT EXISTS idx_n8n_backups_name
      ON n8n_workflow_backups (name);
  `);
  log("info", "Table ready: n8n_workflow_backups");
}

// ── Core backup logic ────────────────────────────────────────────────────────
async function fetchAllWorkflows() {
  const client = n8nClient();
  let allWorkflows = [];
  let cursor = undefined;

  do {
    const params = { limit: 250 };
    if (cursor) params.cursor = cursor;
    const { data } = await client.get("/api/v1/workflows", { params });
    const workflows = data.data ?? data;
    allWorkflows = allWorkflows.concat(workflows);
    cursor = data.nextCursor ?? null;
  } while (cursor);

  return allWorkflows;
}

async function fetchWorkflowDetail(id) {
  const { data } = await n8nClient().get(`/api/v1/workflows/${id}`);
  return data;
}

async function upsertBackup(workflow) {
  await pool.query(
    `INSERT INTO n8n_workflow_backups
       (workflow_id, name, active, tags, workflow_json, backed_up_at)
     VALUES ($1, $2, $3, $4, $5, NOW())
     ON CONFLICT (workflow_id) DO UPDATE SET
       name          = EXCLUDED.name,
       active        = EXCLUDED.active,
       tags          = EXCLUDED.tags,
       workflow_json = EXCLUDED.workflow_json,
       backed_up_at  = EXCLUDED.backed_up_at`,
    [
      String(workflow.id),
      workflow.name,
      workflow.active ?? false,
      JSON.stringify(workflow.tags ?? []),
      JSON.stringify(workflow),
    ]
  );
}

async function pruneOldSnapshots() {
  const keepDays = parseInt(process.env.RETENTION_DAYS ?? "30", 10);
  if (isNaN(keepDays) || keepDays <= 0) return;

  const cutoff = new Date();
  cutoff.setDate(cutoff.getDate() - keepDays);

  const result = await pool.query(
    `DELETE FROM n8n_workflow_backups WHERE backed_up_at < $1`,
    [cutoff.toISOString()]
  );
  log("info", `Pruned ${result.rowCount} backup(s) older than ${keepDays} days`);
}

// ── Main entry point ─────────────────────────────────────────────────────────
async function runBackup() {
  log("info", "Starting n8n workflow backup...");

  try {
    await ensureTable();

    const workflows = await fetchAllWorkflows();
    log("info", `Found ${workflows.length} workflow(s)`);

    let success = 0, failed = 0;

    for (const wf of workflows) {
      try {
        const detail = await fetchWorkflowDetail(wf.id);
        await upsertBackup(detail);
        log("info", `Backed up: [${wf.id}] ${wf.name}`);
        success++;
      } catch (err) {
        log("error", `Failed:    [${wf.id}] ${wf.name}`, err.message);
        failed++;
      }
    }

    await pruneOldSnapshots();
    log("info", `Backup complete — ${success} succeeded, ${failed} failed`);
  } catch (err) {
    log("error", "Backup run aborted", err.message);
    if (require.main === module) process.exitCode = 1;
  } finally {
    if (require.main === module) await pool.end();
  }
}

module.exports = { runBackup, pool };

if (require.main === module) {
  runBackup();
}