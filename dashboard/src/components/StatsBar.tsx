import React from 'react';
import { Job, RunSummary } from '../types';
import { Calendar, CheckCircle2, AlertTriangle, PlayCircle, Layers } from 'lucide-react';

interface StatsBarProps {
  jobs: Job[] ;
  runs: RunSummary[];
  totalRuns: number;
}

export const StatsBar: React.FC<StatsBarProps> = ({ jobs, runs, totalRuns }) => {
  const activeJobs =  jobs?.filter((j) => j.enabled).length;
  const runningRuns = runs.filter((r) => r.status === 'RUNNING').length;
  const succeededRuns = runs.filter((r) => r.status === 'SUCCEEDED').length;
  const retryingOrDead = runs.filter((r) => r.status === 'RETRYING' || r.status === 'DEAD').length;

  const statItems = [
    {
      label: 'Configured Jobs',
      value: jobs?.length || 0,
      sub: `${activeJobs} active · ${(jobs?.length || 0) - activeJobs} paused`,
      icon: <Calendar size={16} color="var(--text-muted)" />,
    },
    {
      label: 'Active Executions',
      value: runningRuns,
      sub: 'Currently in worker loop',
      icon: <PlayCircle size={16} color="var(--accent-green)" />,
    },
    {
      label: 'Total Recorded Runs',
      value: totalRuns,
      sub: 'Across all schedules',
      icon: <Layers size={16} color="var(--text-muted)" />,
    },
    {
      label: 'Succeeded (Recent)',
      value: succeededRuns,
      sub: 'Executed & verified',
      icon: <CheckCircle2 size={16} color="var(--accent-green)" />,
    },
    {
      label: 'Retries / Dead',
      value: retryingOrDead,
      sub: 'Backoff / DLQ',
      icon: <AlertTriangle size={16} color="var(--accent-orange)" />,
    },
  ];

  return (
    <div style={{
      display: 'grid',
      gridTemplateColumns: 'repeat(auto-fit, minmax(190px, 1fr))',
      gap: '1px',
      marginBottom: '1.5rem',
      border: '1px solid var(--border-color)',
      borderRadius: '8px',
      overflow: 'hidden',
      background: 'var(--border-color)',
    }}>
      {statItems.map((stat, i) => (
        <div
          key={i}
          style={{
            background: 'var(--bg-secondary)',
            padding: '1rem 1.25rem',
            display: 'flex',
            flexDirection: 'column',
            gap: '0.5rem',
          }}
        >
          <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
            <span style={{ fontSize: '0.75rem', color: 'var(--text-muted)', fontWeight: 500 }}>
              {stat.label}
            </span>
            {stat.icon}
          </div>
          <div>
            <div style={{ fontSize: '1.5rem', fontWeight: 700, color: 'var(--text-main)', letterSpacing: '-0.02em' }}>
              {stat.value}
            </div>
            <div style={{ fontSize: '0.72rem', color: 'var(--text-dim)', marginTop: '1px' }}>
              {stat.sub}
            </div>
          </div>
        </div>
      ))}
    </div>
  );
};
