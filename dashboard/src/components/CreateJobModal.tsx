import React, { useState } from 'react';
import { createJob } from '../api';
import { X, PlusCircle } from 'lucide-react';

interface CreateJobModalProps {
  isOpen: boolean;
  onClose: () => void;
  onSuccess: () => void;
}

export const CreateJobModal: React.FC<CreateJobModalProps> = ({ isOpen, onClose, onSuccess }) => {
  const [name, setName] = useState('');
  const [cronExpr, setCronExpr] = useState('* * * * *');
  const [timezone, setTimezone] = useState('UTC');
  const [maxRetries, setMaxRetries] = useState(3);
  const [timeoutSeconds, setTimeoutSeconds] = useState(60);
  const [payloadText, setPayloadText] = useState('{\n  "action": "sync_inventory"\n}');
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  if (!isOpen) return null;

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);

    let parsedPayload: Record<string, unknown> = {};
    try {
      parsedPayload = JSON.parse(payloadText);
    } catch {
      setError('Payload must be valid JSON');
      return;
    }

    try {
      setSubmitting(true);
      await createJob({
        name,
        cron_expr: cronExpr,
        timezone,
        max_retries: maxRetries,
        timeout_seconds: timeoutSeconds,
        payload: parsedPayload,
      });
      onSuccess();
      onClose();
    } catch (err: any) {
      setError(err.message || 'Failed to create job');
    } finally {
      setSubmitting(false);
    }
  };

  const inputStyle: React.CSSProperties = {
    width: '100%',
    padding: '7px 10px',
    borderRadius: '5px',
    border: '1px solid var(--border-color)',
    background: 'var(--bg-primary)',
    color: 'var(--text-main)',
    fontSize: '0.8rem',
  };

  const labelStyle: React.CSSProperties = {
    display: 'block',
    fontSize: '0.72rem',
    fontWeight: 600,
    color: 'var(--text-muted)',
    marginBottom: '4px',
  };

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
      padding: '1rem',
    }}>
      <div style={{
        background: '#181817',
        border: '1px solid var(--border-color)',
        borderRadius: '8px',
        width: '100%',
        maxWidth: '520px',
        boxShadow: '0 20px 40px rgba(0, 0, 0, 0.5)',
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
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
            <PlusCircle size={15} color="var(--text-muted)" />
            <h3 style={{ margin: 0, fontSize: '0.9rem', fontWeight: 600, color: 'var(--text-main)' }}>Register New Job</h3>
          </div>
          <button
            onClick={onClose}
            style={{
              background: 'transparent',
              border: 'none',
              color: 'var(--text-muted)',
              cursor: 'pointer',
              display: 'flex',
              alignItems: 'center',
              padding: '2px',
            }}
          >
            <X size={16} />
          </button>
        </div>

        {/* Form */}
        <form onSubmit={handleSubmit} style={{ padding: '1.25rem' }}>
          {error && (
            <div style={{
              padding: '0.6rem 0.85rem',
              background: '#1f1010',
              border: '1px solid #3d2020',
              borderRadius: '5px',
              color: 'var(--accent-red)',
              fontSize: '0.78rem',
              marginBottom: '1rem',
            }}>
              {error}
            </div>
          )}

          <div style={{ display: 'flex', flexDirection: 'column', gap: '0.9rem' }}>
            <div>
              <label style={labelStyle}>Job Name</label>
              <input
                type="text"
                required
                placeholder="e.g. email-digest"
                value={name}
                onChange={(e) => setName(e.target.value)}
                style={inputStyle}
              />
            </div>

            <div>
              <label style={labelStyle}>Cron Expression</label>
              <input
                type="text"
                required
                className="font-mono"
                placeholder="* * * * *"
                value={cronExpr}
                onChange={(e) => setCronExpr(e.target.value)}
                style={{ ...inputStyle, color: 'var(--accent)' }}
              />
              <div style={{ display: 'flex', gap: '4px', marginTop: '5px' }}>
                {['* * * * *', '*/5 * * * *', '0 * * * *'].map((preset) => (
                  <button
                    type="button"
                    key={preset}
                    onClick={() => setCronExpr(preset)}
                    style={{
                      background: 'var(--bg-card)',
                      border: '1px solid var(--border-color)',
                      color: 'var(--text-muted)',
                      borderRadius: '3px',
                      padding: '2px 7px',
                      fontSize: '0.68rem',
                      cursor: 'pointer',
                      fontFamily: 'JetBrains Mono, monospace',
                    }}
                  >
                    {preset}
                  </button>
                ))}
              </div>
            </div>

            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr 1fr', gap: '0.75rem' }}>
              <div>
                <label style={labelStyle}>Timezone</label>
                <input
                  type="text"
                  value={timezone}
                  onChange={(e) => setTimezone(e.target.value)}
                  style={inputStyle}
                />
              </div>

              <div>
                <label style={labelStyle}>Max Retries</label>
                <input
                  type="number"
                  min="0"
                  max="10"
                  value={maxRetries}
                  onChange={(e) => setMaxRetries(parseInt(e.target.value, 10) || 0)}
                  style={inputStyle}
                />
              </div>

              <div>
                <label style={labelStyle}>Timeout (s)</label>
                <input
                  type="number"
                  min="1"
                  max="3600"
                  value={timeoutSeconds}
                  onChange={(e) => setTimeoutSeconds(parseInt(e.target.value, 10) || 60)}
                  style={inputStyle}
                />
              </div>
            </div>

            <div>
              <label style={labelStyle}>Payload JSON</label>
              <textarea
                rows={3}
                className="font-mono"
                value={payloadText}
                onChange={(e) => setPayloadText(e.target.value)}
                style={{
                  ...inputStyle,
                  resize: 'vertical',
                  color: '#a8a8a4',
                  lineHeight: 1.6,
                }}
              />
            </div>
          </div>

          <div style={{
            marginTop: '1.1rem',
            display: 'flex',
            justifyContent: 'flex-end',
            gap: '8px',
          }}>
            <button
              type="button"
              onClick={onClose}
              style={{
                background: 'var(--bg-card)',
                color: 'var(--text-muted)',
                border: '1px solid var(--border-color)',
                borderRadius: '5px',
                padding: '6px 14px',
                fontSize: '0.8rem',
                cursor: 'pointer',
              }}
            >
              Cancel
            </button>
            <button
              type="submit"
              disabled={submitting}
              style={{
                background: submitting ? 'var(--bg-card)' : '#2a2710',
                color: submitting ? 'var(--text-muted)' : 'var(--accent)',
                border: '1px solid #3a3519',
                borderRadius: '5px',
                padding: '6px 16px',
                fontSize: '0.8rem',
                fontWeight: 600,
                cursor: submitting ? 'not-allowed' : 'pointer',
              }}
            >
              {submitting ? 'Registering…' : 'Register Job'}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
};
