import { useState, useEffect, useCallback } from 'react';
import { Job, RunSummary } from './types';
import { fetchJobs, fetchRuns, checkHealth } from './api';
import { Navbar } from './components/Navbar';
import { StatsBar } from './components/StatsBar';
import { RunsTable } from './components/RunsTable';
import { JobsTable } from './components/JobsTable';
import { LogViewerModal } from './components/LogViewerModal';
import { CreateJobModal } from './components/CreateJobModal';

export function App() {
  const [activeTab, setActiveTab] = useState<'runs' | 'jobs'>('runs');
  const [isLive, setIsLive] = useState<boolean>(true);
  const [isRefreshing, setIsRefreshing] = useState<boolean>(false);
  const [healthy, setHealthy] = useState<boolean | null>(null);

  const [jobs, setJobs] = useState<Job[]>([]);
  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [totalRuns, setTotalRuns] = useState<number>(0);
  const [loading, setLoading] = useState<boolean>(true);

  const [selectedStatus, setSelectedStatus] = useState<string>('ALL');
  const [selectedJobId, setSelectedJobId] = useState<string>('');

  const [inspectRun, setInspectRun] = useState<RunSummary | null>(null);
  const [isCreateJobOpen, setIsCreateJobOpen] = useState<boolean>(false);

  const loadData = useCallback(async (silent = false) => {
    if (!silent) setIsRefreshing(true);
    try {
      const healthRes = await checkHealth().catch(() => null);
      setHealthy(healthRes ? healthRes.status === 'ok' : false);

      const [jobsData, runsData] = await Promise.all([
        fetchJobs().catch(() => ({ jobs: [], total: 0, limit: 100, offset: 0 })),
        fetchRuns({
          jobId: selectedJobId || undefined,
          status: selectedStatus,
          limit: 50,
        }).catch(() => ({ runs: [], total: 0, limit: 50, offset: 0 })),
      ]);

      setJobs(jobsData.jobs);
      setRuns(runsData.runs);
      setTotalRuns(runsData.total);
    } catch (err) {
      console.error('Failed to load dashboard data', err);
    } finally {
      setLoading(false);
      if (!silent) setIsRefreshing(false);
    }
  }, [selectedJobId, selectedStatus]);

  useEffect(() => {
    loadData();
  }, [loadData]);

  // Polling loop (every 3 seconds when isLive is true)
  useEffect(() => {
    if (!isLive) return;
    const interval = setInterval(() => {
      loadData(true);
    }, 3000);
    return () => clearInterval(interval);
  }, [isLive, loadData]);

  const handleSelectJobForRuns = (jobId: string) => {
    setSelectedJobId(jobId);
    setActiveTab('runs');
  };

  return (
    <div style={{ minHeight: '100vh', display: 'flex', flexDirection: 'column' }}>
      <Navbar  isLive={isLive}  setIsLive={setIsLive} onRefresh={() => loadData(false)} isRefreshing={isRefreshing} healthy={healthy} activeTab={activeTab} setActiveTab={setActiveTab} onOpenCreateJob={() => setIsCreateJobOpen(true)} />
      <main style={{ flex: 1, padding: '1.5rem 1.75rem', maxWidth: '1440px', width: '100%', margin: '0 auto' }}>
        <StatsBar jobs={jobs} runs={runs} totalRuns={totalRuns} />
        {activeTab === 'runs' ? (
          <div>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '0.75rem' }}>
              <h2 style={{ fontSize: '1.1rem', fontWeight: 700, margin: 0 }}>
                Live Execution History & Logs
              </h2>
              <span style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>
                Showing latest {runs.length} runs
              </span>
            </div>
            <RunsTable runs={runs} loading={loading} selectedStatus={selectedStatus} setSelectedStatus={setSelectedStatus} selectedJobId={selectedJobId} setSelectedJobId={setSelectedJobId} onInspectRun={(run) => setInspectRun(run)}/>
          </div>
        ) : (
          <div>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '0.75rem' }}>
              <h2 style={{ fontSize: '1.1rem', fontWeight: 700, margin: 0 }}>
                Registered Cron Jobs
              </h2>
              <span style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>
                {jobs?.length || 0} total definitions
              </span>
            </div>
            <JobsTable jobs={jobs} loading={loading} onRefresh={() => loadData(false)} onSelectJobForRuns={handleSelectJobForRuns} />
          </div>
        )}
      </main>

      <LogViewerModal run={inspectRun} onClose={() => setInspectRun(null)} />

      <CreateJobModal isOpen={isCreateJobOpen} onClose={() => setIsCreateJobOpen(false)} onSuccess={() => loadData(false)} />
    </div>
  );
}

