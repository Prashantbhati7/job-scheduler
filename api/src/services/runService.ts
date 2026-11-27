import { pool } from '../db';

export interface RunSummary {
  id: string;
  job_id: string;
  job_name: string;
  scheduled_for: string;
  status: string;
  attempt: number;
  worker_id: string | null;
  next_retry_at: string | null;
  queued_at: string | null;
  started_at: string | null;
  finished_at: string | null;
  duration_ms: number | null;
  error: string | null;
  created_at: string;
}

export interface RunLog {
  id: string;
  run_id: string;
  attempt: number;
  ts: string;
  level: string;
  message: string;
}

export interface ListRunsOptions {
  jobId?: string;
  status?: string;
  limit?: number;
  offset?: number;
}

export interface ListRunsResult {
  runs: RunSummary[];
  total: number;
  limit: number;
  offset: number;
}

export class NotFoundError extends Error {
  statusCode = 404;
  constructor(message: string) {
    super(message);
    this.name = 'NotFoundError';
  }
}

export class ValidationError extends Error {
  statusCode = 400;
  constructor(message: string) {
    super(message);
    this.name = 'ValidationError';
  }
}

const ALLOWED_STATUSES = new Set([
  'PENDING',
  'QUEUED',
  'RUNNING',
  'SUCCEEDED',
  'FAILED',
  'RETRYING',
  'DEAD',
  'CANCELLED',
]);

export async function listRuns(options: ListRunsOptions = {}): Promise<ListRunsResult> {
  const limit = Math.min(Math.max(options.limit ?? 20, 1), 100);
  const offset = Math.max(options.offset ?? 0, 0);

  if (options.status && !ALLOWED_STATUSES.has(options.status.toUpperCase())) {
    throw new ValidationError(`Invalid status: ${options.status}`);
  }

  const conditions: string[] = [];
  const params: unknown[] = [];
  let paramIdx = 1;

  if (options.jobId) {
    conditions.push(`r.job_id = $${paramIdx++}`);
    params.push(options.jobId);
  }

  if (options.status) {
    conditions.push(`r.status = $${paramIdx++}`);
    params.push(options.status.toUpperCase());
  }

  const whereClause = conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';

  // Get total count
  const countSql = `
    SELECT COUNT(*)::int AS total
    FROM job_runs r
    ${whereClause}
  `;
  const countResult = await pool.query<{ total: number }>(countSql, params);
  const total = countResult.rows[0]?.total ?? 0;

  // Get rows
  const dataParams = [...params, limit, offset];
  const dataSql = `
    SELECT
      r.id,
      r.job_id,
      COALESCE(j.name, 'Unknown') AS job_name,
      r.scheduled_for,
      r.status,
      r.attempt,
      r.worker_id,
      r.next_retry_at,
      r.queued_at,
      r.started_at,
      r.finished_at,
      CASE
        WHEN r.started_at IS NOT NULL AND r.finished_at IS NOT NULL
        THEN ROUND(EXTRACT(EPOCH FROM (r.finished_at - r.started_at)) * 1000)::int
        ELSE NULL
      END AS duration_ms,
      r.error,
      r.created_at
    FROM job_runs r
    LEFT JOIN jobs j ON r.job_id = j.id
    ${whereClause}
    ORDER BY r.scheduled_for DESC, r.created_at DESC
    LIMIT $${paramIdx++}
    OFFSET $${paramIdx++}
  `;

  const { rows } = await pool.query<RunSummary>(dataSql, dataParams);

  return {
    runs: rows,
    total,
    limit,
    offset,
  };
}

export async function getRunById(id: string): Promise<RunSummary> {
  const sql = `
    SELECT
      r.id,
      r.job_id,
      COALESCE(j.name, 'Unknown') AS job_name,
      r.scheduled_for,
      r.status,
      r.attempt,
      r.worker_id,
      r.next_retry_at,
      r.queued_at,
      r.started_at,
      r.finished_at,
      CASE
        WHEN r.started_at IS NOT NULL AND r.finished_at IS NOT NULL
        THEN ROUND(EXTRACT(EPOCH FROM (r.finished_at - r.started_at)) * 1000)::int
        ELSE NULL
      END AS duration_ms,
      r.error,
      r.created_at
    FROM job_runs r
    LEFT JOIN jobs j ON r.job_id = j.id
    WHERE r.id = $1
  `;
  const { rows } = await pool.query<RunSummary>(sql, [id]);
  const run = rows[0];
  if (!run) {
    throw new NotFoundError(`Run with id ${id} not found`);
  }
  return run;
}

export async function getRunLogs(runId: string): Promise<RunLog[]> {
  // First ensure the run exists
  const checkRun = await pool.query('SELECT id FROM job_runs WHERE id = $1', [runId]);
  if (checkRun.rows.length === 0) {
    throw new NotFoundError(`Run with id ${runId} not found`);
  }

  const sql = `
    SELECT
      id::text,
      run_id,
      attempt,
      ts,
      level,
      message
    FROM run_logs
    WHERE run_id = $1
    ORDER BY ts ASC, id ASC
  `;
  const { rows } = await pool.query<RunLog>(sql, [runId]);
  return rows;
}
