export interface Job {
  id: string;
  name: string;
  cron_expr: string;
  timezone: string;
  payload: Record<string, unknown>;
  priority: number;
  max_retries: number;
  timeout_seconds: number;
  enabled: boolean;
  next_run_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface RunSummary {
  id: string;
  job_id: string;
  job_name: string;
  scheduled_for: string;
  status: 'PENDING' | 'QUEUED' | 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'RETRYING' | 'DEAD' | 'CANCELLED';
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
  level: 'INFO' | 'WARN' | 'ERROR' | 'DEBUG';
  message: string;
}

export interface ListRunsResponse {
  runs: RunSummary[];
  total: number;
  limit: number;
  offset: number;
}

export interface ListJobsResponse {
  jobs: Job[];
  total: number;
  data?: Job[];
  limit?: number;
  offset?: number;
}

