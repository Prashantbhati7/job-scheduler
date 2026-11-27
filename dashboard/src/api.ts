import { Job, RunLog, ListRunsResponse, ListJobsResponse } from './types';

const API_BASE = 'http://localhost:3000';

async function handleResponse<T>(res: Response): Promise<T> {
  if (!res.ok) {
    const errorData = await res.json().catch(() => ({ error: res.statusText }));
    throw new Error(errorData.error || `HTTP error ${res.status}`);
  }
  return res.json();
}

export async function checkHealth(): Promise<{ status: string; postgres: boolean }> {
  const res = await fetch(`${API_BASE}/health`);
  return handleResponse(res);
}

export async function fetchJobs(): Promise<ListJobsResponse> {
  const res = await fetch(`${API_BASE}/jobs?limit=100`);
  const json: any = await handleResponse(res);
  const jobsList: Job[] = Array.isArray(json.data) ? json.data : (Array.isArray(json.jobs) ? json.jobs : []);
  return {
    jobs: jobsList,
    data: jobsList,
    total: typeof json.total === 'number' ? json.total : jobsList.length,
    limit: json.limit || 100,
    offset: json.offset || 0,
  };
}

export async function fetchRuns(params: {
  jobId?: string;
  status?: string;
  limit?: number;
  offset?: number;
} = {}): Promise<ListRunsResponse> {
  const searchParams = new URLSearchParams();
  if (params.jobId) searchParams.set('job_id', params.jobId);
  if (params.status && params.status !== 'ALL') searchParams.set('status', params.status);
  if (params.limit) searchParams.set('limit', params.limit.toString());
  if (params.offset) searchParams.set('offset', params.offset.toString());

  const res = await fetch(`${API_BASE}/runs?${searchParams.toString()}`);
  return handleResponse(res);
}

export async function fetchRunLogs(runId: string): Promise<{ run_id: string; logs: RunLog[] }> {
  const res = await fetch(`${API_BASE}/runs/${runId}/logs`);
  return handleResponse(res);
}

export async function pauseJob(id: string): Promise<void> {
  const res = await fetch(`${API_BASE}/jobs/${id}/pause`, { method: 'PATCH' });
  await handleResponse(res);
}

export async function resumeJob(id: string): Promise<void> {
  const res = await fetch(`${API_BASE}/jobs/${id}/resume`, { method: 'PATCH' });
  await handleResponse(res);
}

export async function deleteJob(id: string): Promise<void> {
  const res = await fetch(`${API_BASE}/jobs/${id}`, { method: 'DELETE' });
  await handleResponse(res);
}

export async function createJob(data: {
  name: string;
  cron_expr: string;
  timezone: string;
  payload: Record<string, unknown>;
  max_retries: number;
  timeout_seconds: number;
}): Promise<Job> {
  const res = await fetch(`${API_BASE}/jobs`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(data),
  });
  return handleResponse(res);
}
