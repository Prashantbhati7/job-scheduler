import React, { useEffect, useState, useCallback } from 'react';
import { RunSummary, RunLog } from '../types';
import { fetchRunLogs } from '../api';
import { X, RefreshCw, Terminal, AlertCircle, Copy, Check } from 'lucide-react';

interface LogViewerModalProps {
  run: RunSummary | null;
  onClose: () => void;
}

export const LogViewerModal: React.FC<LogViewerModalProps> = ({ run, onClose }) => {
  const [logs, setLogs] = useState<RunLog[]>([]);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);
  const [copied, setCopied] = useState<boolean>(false);

  const loadLogs = useCallback(async () => {
    if (!run) return;
    try {
      setLoading(true);
      setError(null);
      const data = await fetchRunLogs(run.id);
      setLogs(data.logs);
    } catch (err: any) {
      setError(err.message || 'Failed to fetch logs');
    } finally {
      setLoading(false);
    }
  }, [run]);

  useEffect(() => {
    loadLogs();
  }, [loadLogs]);

  const handleCopyId = () => {
    if (!run) return;
    navigator.clipboard.writeText(run.id);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };

  if (!run) return null;

  return (
    <div style={{
      position: 'fixed',
      top: 0,
      left: 0,
      right: 0,
      bottom: 0,
      backgroundColor: 'rgba(0, 0, 0, 0.7)',
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'center',
      zIndex: 50,
      padding: '1.5rem',
    }}>
      <div style={{
        background: '#141413',
        border: '1px solid var(--border-color)',
        borderRadius: '8px',
        width: '100%',
        maxWidth: '860px',
        maxHeight: '85vh',
        display: 'flex',
        flexDirection: 'column',
        boxShadow: '0 20px 40px rgba(0, 0, 0, 0.6)',
        overflow: 'hidden',
      }}>
        {/* Header */}
        <div style={{
          padding: '0.9rem 1.25rem',
          borderBottom: '1px solid var(--border-color)',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          background: 'var(--bg-card)',
        }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.75rem' }}>
            <Terminal size={16} color="var(--text-muted)" />
            <div>
              <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                <h3 style={{ margin: 0, fontSize: '0.9rem', fontWeight: 600, color: 'var(--text-main)' }}>
                  {run.job_name}
                </h3>
                <span style={{
                  fontSize: '0.68rem',
                  padding: '1px 6px',
                  borderRadius: '3px',
                  background: 'var(--bg-secondary)',
                  border: '1px solid var(--border-color)',
                  color: 'var(--text-muted)',
                  fontWeight: 500,
                }}>
                  attempt #{run.attempt}
                </span>
              </div>
              <div style={{ display: 'flex', alignItems: 'center', gap: '6px', fontSize: '0.7rem', color: 'var(--text-dim)', marginTop: '2px' }}>
                <span className="font-mono">run/{run.id}</span>
                <button
                  onClick={handleCopyId}
                  title="Copy Run ID"
                  style={{
                    background: 'transparent',
                    border: 'none',
                    color: copied ? 'var(--accent-green)' : 'var(--text-dim)',
                    cursor: 'pointer',
                    display: 'flex',
                    alignItems: 'center',
                    padding: '1px',
                  }}
                >
                  {copied ? <Check size={11} /> : <Copy size={11} />}
                </button>
              </div>
            </div>
          </div>

          <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
            <button
              onClick={loadLogs}
              disabled={loading}
              title="Refresh logs"
              style={{
                background: 'var(--bg-secondary)',
                border: '1px solid var(--border-color)',
                color: 'var(--text-muted)',
                borderRadius: '4px',
                padding: '5px',
                cursor: loading ? 'not-allowed' : 'pointer',
                display: 'flex',
                alignItems: 'center',
              }}
            >
              <RefreshCw size={13} style={{ animation: loading ? 'spin 1s linear infinite' : 'none' }} />
            </button>
            <button
              onClick={onClose}
              style={{
                background: 'var(--bg-secondary)',
                border: '1px solid var(--border-color)',
                color: 'var(--text-muted)',
                borderRadius: '4px',
                padding: '5px',
                cursor: 'pointer',
                display: 'flex',
                alignItems: 'center',
              }}
            >
              <X size={14} />
            </button>
          </div>
        </div>

        {/* Run Details Ribbon */}
        <div style={{
          display: 'grid',
          gridTemplateColumns: 'repeat(4, 1fr)',
          borderBottom: '1px solid var(--border-color)',
          fontSize: '0.72rem',
        }}>
          {[
            { label: 'Status', value: run.status },
            { label: 'Worker', value: run.worker_id || 'unassigned', mono: true },
            { label: 'Scheduled', value: new Date(run.scheduled_for).toLocaleTimeString([], { hour12: false }) },
            { label: 'Duration', value: run.duration_ms !== null ? `${run.duration_ms} ms` : '—', mono: true },
          ].map((item, i) => (
            <div key={i} style={{ padding: '0.5rem 1.25rem', borderRight: i < 3 ? '1px solid var(--border-color)' : 'none' }}>
              <div style={{ color: 'var(--text-dim)', marginBottom: '1px' }}>{item.label}</div>
              <div className={item.mono ? 'font-mono' : ''} style={{ color: 'var(--text-muted)', fontWeight: 500 }}>
                {item.value}
              </div>
            </div>
          ))}
        </div>

        {/* Error Callout */}
        {run.error && (
          <div style={{
            margin: '0.75rem 1.25rem 0',
            padding: '0.65rem 0.9rem',
            background: '#1f1010',
            border: '1px solid #3d2020',
            borderRadius: '5px',
            color: 'var(--accent-red)',
            fontSize: '0.78rem',
            display: 'flex',
            alignItems: 'flex-start',
            gap: '8px',
          }}>
            <AlertCircle size={14} style={{ marginTop: '1px', flexShrink: 0 }} />
            <div>
              <div style={{ fontWeight: 600, marginBottom: '2px' }}>Execution Error</div>
              <div className="font-mono" style={{ wordBreak: 'break-all', color: '#c47070' }}>
                {run.error}
              </div>
            </div>
          </div>
        )}

        {/* Logs Terminal Area */}
        <div style={{
          flex: 1,
          overflowY: 'auto',
          padding: '1rem 1.25rem',
          background: '#0d0d0c',
          fontFamily: 'JetBrains Mono, monospace',
          fontSize: '0.775rem',
          minHeight: '260px',
        }}>
          {loading && logs.length === 0 ? (
            <div style={{ color: 'var(--text-dim)', textAlign: 'center', padding: '2rem' }}>
              Fetching logs...
            </div>
          ) : error ? (
            <div style={{ color: 'var(--accent-red)', textAlign: 'center', padding: '2rem' }}>
              {error}
            </div>
          ) : logs.length === 0 ? (
            <div style={{ color: 'var(--text-dim)', textAlign: 'center', padding: '2rem' }}>
              No structured logs recorded for this run.
            </div>
          ) : (
            <div style={{ display: 'flex', flexDirection: 'column', gap: '6px' }}>
              {logs.map((log) => {
                const isError = log.level === 'ERROR';
                const isWarn = log.level === 'WARN';
                const levelColor = isError ? 'var(--accent-red)' : isWarn ? 'var(--accent-orange)' : 'var(--accent-info)';
                const levelBg = isError ? '#1f1010' : isWarn ? '#1f1808' : '#101820';

                return (
                  <div
                    key={log.id}
                    style={{
                      display: 'flex',
                      alignItems: 'flex-start',
                      gap: '10px',
                      padding: '3px 6px',
                      borderRadius: '3px',
                      background: isError ? '#160c0c' : 'transparent',
                    }}
                  >
                    <span style={{ color: 'var(--text-dim)', fontSize: '0.7rem', flexShrink: 0 }}>
                      {new Date(log.ts).toISOString().split('T')[1]?.replace('Z', '')}
                    </span>
                    <span style={{
                      padding: '0px 5px',
                      borderRadius: '3px',
                      fontSize: '0.65rem',
                      fontWeight: 700,
                      background: levelBg,
                      color: levelColor,
                      flexShrink: 0,
                      letterSpacing: '0.03em',
                    }}>
                      {log.level}
                    </span>
                    <span style={{ color: '#c8c8c5', wordBreak: 'break-word', flex: 1 }}>
                      {log.message}
                    </span>
                  </div>
                );
              })}
            </div>
          )}
        </div>

        {/* Footer */}
        <div style={{
          padding: '0.65rem 1.25rem',
          borderTop: '1px solid var(--border-color)',
          background: 'var(--bg-card)',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          fontSize: '0.7rem',
          color: 'var(--text-dim)',
        }}>
          <div>
            {logs.length} line{logs.length === 1 ? '' : 's'} from <span className="font-mono" style={{ color: 'var(--text-muted)' }}>run_logs</span>
          </div>
          <button
            onClick={onClose}
            style={{
              background: 'var(--bg-secondary)',
              color: 'var(--text-muted)',
              border: '1px solid var(--border-color)',
              borderRadius: '4px',
              padding: '4px 12px',
              cursor: 'pointer',
              fontSize: '0.75rem',
              fontWeight: 500,
            }}
          >
            Close
          </button>
        </div>
      </div>
    </div>
  );
};
