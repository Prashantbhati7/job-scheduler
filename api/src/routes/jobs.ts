import { Router } from 'express';
import * as jobController from '../controllers/jobController';
import * as runController from '../controllers/runController';

export const jobsRouter = Router();

jobsRouter.post('/', jobController.createJob);
jobsRouter.get('/', jobController.listJobs);
jobsRouter.get('/:id', jobController.getJobById);
jobsRouter.get('/:id/runs', runController.listJobRuns);
jobsRouter.patch('/:id/pause', jobController.pauseJob);
jobsRouter.patch('/:id/resume', jobController.resumeJob);
jobsRouter.delete('/:id', jobController.deleteJob);
