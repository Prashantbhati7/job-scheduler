import { Router } from 'express';
import * as runController from '../controllers/runController';

export const runsRouter = Router();

runsRouter.get('/', runController.listRuns);
runsRouter.get('/:id', runController.getRunById);
runsRouter.get('/:id/logs', runController.getRunLogs);

