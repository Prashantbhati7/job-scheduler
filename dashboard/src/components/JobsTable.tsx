import React from 'react';
import { Job } from '../types';
import { pauseJob, resumeJob, deleteJob } from '../api';
import { Play, Pause, Trash2, Clock, Globe } from 'lucide-react';

interface JobsTableProps {
  jobs: Job[];
  loading: boolean;
  onRefresh: () => void;
  onSelectJobForRuns: (jobId: string) => void;
}

export const JobsTable: React.FC<JobsTableProps> = ({
  jobs,
  loading,
  onRefresh,
  onSelectJobForRuns,
}) => {
  const handleToggleStatus = async (job: Job) => {
    try {
      if (job.enabled) {
        await pauseJob(job.id);
      } else {
        await resumeJob(job.id);
      }
      onRefresh();
    } catch (err: any) {
      alert(`Failed to toggle job: ${err.message}`);
    }
  };

  const handleDelete = async (id: string, name: string) => {
    if (!confirm(`Are you sure you want to delete job "${name}"?`)) return;
    try {
      await deleteJob(id);
      onRefresh();
    } catch (err: any) {
      alert(`Failed to delete job: ${err.message}`);
    }
  };

  return (
    <div style={{
      background: 'var(--bg-secondary)',
      border: '1px solid var(--border-color)',
      borderRadius: '8px',
      overflow: 'hidden',
    }}>
      <div style={{ overflowX: 'auto' }}>
        <table style={{ width: '100%', borderCollapse: 'collapse', textAlign: 'left', fontSize: '0.8rem' }}>
          <thead>
            <tr style={{ background: 'var(--bg-card)', color: 'var(--text-muted)', borderBottom: '1px solid var(--border-color)', fontSize: '0.72rem', fontWeight: 500 }}>
              <th style={{ padding: '10px 16px' }}>Status</th>
              <th style={{ padding: '10px 16px' }}>Name / ID</th>
              <th style={{ padding: '10px 16px' }}>Cron</th>
              <th style={{ padding: '10px 16px' }}>Timezone</th>
              <th style={{ padding: '10px 16px' }}>Next Run</th>
              <th style={{ padding: '10px 16px' }}>Retries / Timeout</th>
              <th style={{ padding: '10px 16px', textAlign: 'right' }}>Actions</th>
            </tr>
          </thead>
          <tbody>
            {loading && jobs?.length === 0 ? (
              <tr>
                <td colSpan={7} style={{ padding: '2rem', textAlign: 'center', color: 'var(--text-dim)' }}>
                  Loading configured jobs...
                </td>
              </tr>
            ) : (jobs?.length || 0) === 0 ? (
              <tr>
                <td colSpan={7} style={{ padding: '2.5rem', textAlign: 'center', color: 'var(--text-dim)' }}>
                  <div style={{ color: 'var(--text-muted)', marginBottom: '4px' }}>No jobs registered.</div>
                  <div style={{ fontSize: '0.72rem' }}>Click "+ New Job" to register one.</div>
                </td>
              </tr>
            ) : (
              jobs.map((job) => (
                <tr
                  key={job.id}
                  style={{
                    borderBottom: '1px solid var(--border-subtle)',
                    transition: 'background 0.1s ease',
                  }}
                  onMouseEnter={(e) => (e.currentTarget.style.backgroundColor = '#1c1c1b')}
                  onMouseLeave={(e) => (e.currentTarget.style.backgroundColor = 'transparent')}
                >
                  <td style={{ padding: '10px 16px' }}>
                    <span style={{
                      display: 'inline-flex',
                      alignItems: 'center',
                      gap: '5px',
                      background: job.enabled ? '#1a2e1a' : 'var(--bg-card)',
                      color: job.enabled ? '#5a9e72' : 'var(--text-muted)',
                      border: `1px solid ${job.enabled ? '#2a4a2a' : 'var(--border-color)'}`,
                      borderRadius: '4px',
                      padding: '2px 8px',
                      fontSize: '0.72rem',
                      fontWeight: 600,
                    }}>
                      <span style={{
                        width: '5px',
                        height: '5px',
                        borderRadius: '50%',
                        background: job.enabled ? '#5a9e72' : 'var(--text-dim)',
                      }} />
                      {job.enabled ? 'ACTIVE' : 'PAUSED'}
                    </span>
                  </td>
                  <td style={{ padding: '10px 16px' }}>
                    <div style={{ fontWeight: 600, color: 'var(--text-main)' }}>{job.name}</div>
                    <div style={{ fontSize: '0.68rem', color: 'var(--text-dim)' }} className="font-mono">
                      {job.id}
                    </div>
                  </td>
                  <td style={{ padding: '10px 16px' }}>
                    <span style={{
                      padding: '2px 7px',
                      background: 'var(--bg-card)',
                      border: '1px solid var(--border-color)',
                      borderRadius: '3px',
                      fontFamily: 'JetBrains Mono, monospace',
                      fontSize: '0.72rem',
                      color: 'var(--accent)',
                    }}>
                      {job.cron_expr}
                    </span>
                  </td>
                  <td style={{ padding: '10px 16px', color: 'var(--text-muted)' }}>
                    <span style={{ display: 'inline-flex', alignItems: 'center', gap: '4px', fontSize: '0.75rem' }}>
                      <Globe size={12} />
                      {job.timezone}
                    </span>
                  </td>
                  <td style={{ padding: '10px 16px' }}>
                    {job.next_run_at ? (
                      <span style={{ display: 'inline-flex', alignItems: 'center', gap: '4px', color: 'var(--text-muted)', fontSize: '0.75rem' }}>
                        <Clock size={12} />
                        {new Date(job.next_run_at).toLocaleTimeString([], { hour12: false })}
                      </span>
                    ) : (
                      <span style={{ color: 'var(--text-dim)' }}>—</span>
                    )}
                  </td>
                  <td style={{ padding: '10px 16px', color: 'var(--text-muted)', fontSize: '0.75rem' }}>
                    {job.max_retries}r · {job.timeout_seconds}s
                  </td>
                  <td style={{ padding: '10px 16px', textAlign: 'right' }}>
                    <div style={{ display: 'inline-flex', alignItems: 'center', gap: '4px' }}>
                      <button
                        onClick={() => onSelectJobForRuns(job.id)}
                        title="View executions"
                        style={{
                          background: 'var(--bg-card)',
                          color: 'var(--text-muted)',
                          border: '1px solid var(--border-color)',
                          borderRadius: '4px',
                          padding: '4px 8px',
                          fontSize: '0.72rem',
                          cursor: 'pointer',
                          fontWeight: 500,
                        }}
                      >
                        Runs
                      </button>

                      <button
                        onClick={() => handleToggleStatus(job)}
                        title={job.enabled ? 'Pause Job' : 'Resume Job'}
                        style={{
                          background: 'var(--bg-card)',
                          color: job.enabled ? 'var(--accent-orange)' : 'var(--accent-green)',
                          border: '1px solid var(--border-color)',
                          borderRadius: '4px',
                          padding: '4px 7px',
                          cursor: 'pointer',
                          display: 'flex',
                          alignItems: 'center',
                        }}
                      >
                        {job.enabled ? <Pause size={12} /> : <Play size={12} />}
                      </button>

                      <button
                        onClick={() => handleDelete(job.id, job.name)}
                        title="Delete Job"
                        style={{
                          background: 'var(--bg-card)',
                          color: 'var(--accent-red)',
                          border: '1px solid var(--border-color)',
                          borderRadius: '4px',
                          padding: '4px 7px',
                          cursor: 'pointer',
                          display: 'flex',
                          alignItems: 'center',
                        }}
                      >
                        <Trash2 size={12} />
                      </button>
                    </div>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
};
