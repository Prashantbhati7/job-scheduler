import React from 'react';
import { RunSummary } from '../types';
import { Terminal, Clock, CheckCircle, AlertCircle, RefreshCw, XCircle } from 'lucide-react';

interface RunsTableProps {
  runs: RunSummary[];
  loading: boolean;
  selectedStatus: string;
  setSelectedStatus: (status: string) => void;
  selectedJobId: string;
  setSelectedJobId: (jobId: string) => void;
  onInspectRun: (run: RunSummary) => void;
}

export const RunsTable: React.FC<RunsTableProps> = ({
  runs,
  loading,
  selectedStatus,
  setSelectedStatus,
  selectedJobId,
  setSelectedJobId,
  onInspectRun,
}) => {
  const statuses = ['ALL', 'RUNNING', 'SUCCEEDED', 'RETRYING', 'DEAD', 'QUEUED', 'PENDING'];

  const getStatusBadge = (status: RunSummary['status']) => {
    switch (status) {
      case 'RUNNING':
        return (
          <span style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '5px',
            background: '#1a2e1a',
            color: '#6db87d',
            border: '1px solid #2a4a2a',
            borderRadius: '4px',
            padding: '2px 8px',
            fontSize: '0.72rem',
            fontWeight: 600,
          }}>
            <span style={{ width: '5px', height: '5px', borderRadius: '50%', background: '#6db87d', animation: 'blink 1.5s infinite' }} />
            RUNNING
          </span>
        );
      case 'SUCCEEDED':
        return (
          <span style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '4px',
            background: '#1a271a',
            color: '#5a9e72',
            border: '1px solid #274027',
            borderRadius: '4px',
            padding: '2px 8px',
            fontSize: '0.72rem',
            fontWeight: 600,
          }}>
            <CheckCircle size={11} />
            SUCCEEDED
          </span>
        );
      case 'RETRYING':
        return (
          <span style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '4px',
            background: '#271f10',
            color: '#c27c3a',
            border: '1px solid #3d2f14',
            borderRadius: '4px',
            padding: '2px 8px',
            fontSize: '0.72rem',
            fontWeight: 600,
          }}>
            <RefreshCw size={11} />
            RETRYING
          </span>
        );
      case 'DEAD':
        return (
          <span style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '4px',
            background: '#271414',
            color: '#b85050',
            border: '1px solid #3d2020',
            borderRadius: '4px',
            padding: '2px 8px',
            fontSize: '0.72rem',
            fontWeight: 600,
          }}>
            <XCircle size={11} />
            DEAD
          </span>
        );
      case 'QUEUED':
        return (
          <span style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '4px',
            background: '#141e27',
            color: '#5b8db0',
            border: '1px solid #1e3040',
            borderRadius: '4px',
            padding: '2px 8px',
            fontSize: '0.72rem',
            fontWeight: 600,
          }}>
            <Clock size={11} />
            QUEUED
          </span>
        );
      default:
        return (
          <span style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '4px',
            background: 'var(--bg-card)',
            color: 'var(--text-muted)',
            border: '1px solid var(--border-color)',
            borderRadius: '4px',
            padding: '2px 8px',
            fontSize: '0.72rem',
            fontWeight: 600,
          }}>
            {status}
          </span>
        );
    }
  };

  const formatTimestamp = (isoStr: string) => {
    try {
      const d = new Date(isoStr);
      return d.toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' }) +
        ` (${d.toLocaleDateString([], { month: 'short', day: 'numeric' })})`;
    } catch {
      return isoStr;
    }
  };

  return (
    <div style={{
      background: 'var(--bg-secondary)',
      border: '1px solid var(--border-color)',
      borderRadius: '8px',
      overflow: 'hidden',
    }}>
      {/* Table Header Controls */}
      <div style={{
        padding: '0.75rem 1rem',
        borderBottom: '1px solid var(--border-color)',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'space-between',
        flexWrap: 'wrap',
        gap: '0.5rem',
        background: 'var(--bg-card)',
      }}>
        {/* Status Filter Tabs */}
        <div style={{ display: 'flex', gap: '2px', flexWrap: 'wrap' }}>
          {statuses.map((st) => (
            <button
              key={st}
              onClick={() => setSelectedStatus(st)}
              style={{
                background: selectedStatus === st ? '#2c2c2a' : 'transparent',
                color: selectedStatus === st ? 'var(--text-main)' : 'var(--text-muted)',
                border: selectedStatus === st ? '1px solid var(--border-color)' : '1px solid transparent',
                borderRadius: '4px',
                padding: '3px 9px',
                fontSize: '0.72rem',
                fontWeight: 500,
                cursor: 'pointer',
              }}
            >
              {st}
            </button>
          ))}
        </div>

        {selectedJobId && (
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
            <span style={{ fontSize: '0.72rem', color: 'var(--text-muted)' }}>
              Job: <span className="font-mono">{selectedJobId.slice(0, 8)}…</span>
            </span>
            <button
              onClick={() => setSelectedJobId('')}
              style={{
                background: 'var(--bg-card)',
                color: 'var(--text-muted)',
                border: '1px solid var(--border-color)',
                borderRadius: '4px',
                padding: '2px 7px',
                fontSize: '0.7rem',
                cursor: 'pointer',
              }}
            >
              Clear
            </button>
          </div>
        )}
      </div>

      {/* Table */}
      <div style={{ overflowX: 'auto' }}>
        <table style={{ width: '100%', borderCollapse: 'collapse', textAlign: 'left', fontSize: '0.8rem' }}>
          <thead>
            <tr style={{ background: 'var(--bg-card)', color: 'var(--text-muted)', borderBottom: '1px solid var(--border-color)', fontSize: '0.72rem', fontWeight: 500 }}>
              <th style={{ padding: '9px 14px' }}>Status</th>
              <th style={{ padding: '9px 14px' }}>Job Name</th>
              <th style={{ padding: '9px 14px' }}>Attempt</th>
              <th style={{ padding: '9px 14px' }}>Scheduled For</th>
              <th style={{ padding: '9px 14px' }}>Duration</th>
              <th style={{ padding: '9px 14px' }}>Worker ID</th>
              <th style={{ padding: '9px 14px' }}>Error</th>
              <th style={{ padding: '9px 14px', textAlign: 'right' }}>Logs</th>
            </tr>
          </thead>
          <tbody>
            {loading && runs.length === 0 ? (
              <tr>
                <td colSpan={8} style={{ padding: '2rem', textAlign: 'center', color: 'var(--text-dim)' }}>
                  Loading run history...
                </td>
              </tr>
            ) : runs.length === 0 ? (
              <tr>
                <td colSpan={8} style={{ padding: '2.5rem', textAlign: 'center', color: 'var(--text-dim)' }}>
                  <AlertCircle size={24} style={{ margin: '0 auto 8px', display: 'block', opacity: 0.4 }} />
                  <div style={{ color: 'var(--text-muted)' }}>No runs found matching the criteria.</div>
                  <div style={{ fontSize: '0.72rem', marginTop: '4px' }}>
                    Schedule or trigger a job to see runs appear here.
                  </div>
                </td>
              </tr>
            ) : (
              runs.map((run) => (
                <tr
                  key={run.id}
                  style={{
                    borderBottom: '1px solid var(--border-subtle)',
                    transition: 'background 0.1s ease',
                  }}
                  onMouseEnter={(e) => (e.currentTarget.style.backgroundColor = '#1c1c1b')}
                  onMouseLeave={(e) => (e.currentTarget.style.backgroundColor = 'transparent')}
                >
                  <td style={{ padding: '9px 14px' }}>{getStatusBadge(run.status)}</td>
                  <td style={{ padding: '9px 14px', fontWeight: 600 }}>
                    <div style={{ color: 'var(--text-main)' }}>{run.job_name}</div>
                    <div style={{ fontSize: '0.68rem', color: 'var(--text-dim)' }} className="font-mono">
                      {run.job_id.slice(0, 8)}…
                    </div>
                  </td>
                  <td style={{ padding: '9px 14px' }}>
                    <span style={{
                      padding: '1px 6px',
                      background: 'var(--bg-card)',
                      border: '1px solid var(--border-color)',
                      borderRadius: '3px',
                      fontSize: '0.72rem',
                      fontFamily: 'JetBrains Mono, monospace',
                      color: 'var(--text-muted)',
                    }}>
                      #{run.attempt}
                    </span>
                  </td>
                  <td style={{ padding: '9px 14px', color: 'var(--text-muted)', fontSize: '0.75rem' }}>
                    {formatTimestamp(run.scheduled_for)}
                  </td>
                  <td style={{ padding: '9px 14px' }}>
                    {run.duration_ms !== null ? (
                      <span className="font-mono" style={{ color: 'var(--text-main)', fontSize: '0.75rem' }}>
                        {run.duration_ms} ms
                      </span>
                    ) : run.status === 'RUNNING' ? (
                      <span style={{ color: 'var(--accent-green)', fontSize: '0.72rem' }}>in progress</span>
                    ) : (
                      <span style={{ color: 'var(--text-dim)' }}>—</span>
                    )}
                  </td>
                  <td style={{ padding: '9px 14px', color: 'var(--text-dim)', fontSize: '0.72rem' }}>
                    <span className="font-mono">
                      {run.worker_id ? run.worker_id.split('-').slice(0, 2).join('-') : 'unassigned'}
                    </span>
                  </td>
                  <td style={{ padding: '9px 14px', maxWidth: '200px' }}>
                    {run.error ? (
                      <span style={{ color: 'var(--accent-red)', fontSize: '0.72rem' }} title={run.error}>
                        {run.error.length > 35 ? `${run.error.slice(0, 35)}…` : run.error}
                      </span>
                    ) : (
                      <span style={{ color: 'var(--text-dim)', fontSize: '0.72rem' }}>—</span>
                    )}
                  </td>
                  <td style={{ padding: '9px 14px', textAlign: 'right' }}>
                    <button
                      onClick={() => onInspectRun(run)}
                      style={{
                        display: 'inline-flex',
                        alignItems: 'center',
                        gap: '4px',
                        background: 'var(--bg-card)',
                        color: 'var(--text-muted)',
                        border: '1px solid var(--border-color)',
                        borderRadius: '4px',
                        padding: '3px 9px',
                        fontSize: '0.72rem',
                        fontWeight: 500,
                        cursor: 'pointer',
                      }}
                    >
                      <Terminal size={12} />
                      Logs
                    </button>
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
