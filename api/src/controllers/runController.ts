import { Request, Response, NextFunction } from 'express';
import * as runService from '../services/runService';

function getParamId(req: Request): string {
  const { id } = req.params;
  return Array.isArray(id) ? (id[0] || '') : (id || '');
}

export async function listRuns(req: Request, res: Response, next: NextFunction): Promise<void> {
  try {
    const limit = req.query.limit ? parseInt(req.query.limit as string, 10) : undefined;
    const offset = req.query.offset ? parseInt(req.query.offset as string, 10) : undefined;
    const status = typeof req.query.status === 'string' ? req.query.status : undefined;
    const jobId = typeof req.query.job_id === 'string' ? req.query.job_id : undefined;

    const result = await runService.listRuns({ jobId, status, limit, offset });
    res.status(200).json(result);
  } catch (err) {
    next(err);
  }
}

export async function getRunById(req: Request, res: Response, next: NextFunction): Promise<void> {
  try {
    const run = await runService.getRunById(getParamId(req));
    res.status(200).json(run);
  } catch (err) {
    next(err);
  }
}

export async function getRunLogs(req: Request, res: Response, next: NextFunction): Promise<void> {
  try {
    const runId = getParamId(req);
    const logs = await runService.getRunLogs(runId);
    res.status(200).json({ run_id: runId, logs });
  } catch (err) {
    next(err);
  }
}

export async function listJobRuns(req: Request, res: Response, next: NextFunction): Promise<void> {
  try {
    const jobId = getParamId(req);
    const limit = req.query.limit ? parseInt(req.query.limit as string, 10) : undefined;
    const offset = req.query.offset ? parseInt(req.query.offset as string, 10) : undefined;
    const status = typeof req.query.status === 'string' ? req.query.status : undefined;

    const result = await runService.listRuns({ jobId, status, limit, offset });
    res.status(200).json(result);
  } catch (err) {
    next(err);
  }
}

