import React from 'react';
import { RefreshCw, Activity, Server, Clock } from 'lucide-react';

interface NavbarProps {
  isLive: boolean;
  setIsLive: (live: boolean) => void;
  onRefresh: () => void;
  isRefreshing: boolean;
  healthy: boolean | null;
  activeTab: 'runs' | 'jobs';
  setActiveTab: (tab: 'runs' | 'jobs') => void;
  onOpenCreateJob: () => void;
}

export const Navbar: React.FC<NavbarProps> = ({
  isLive,
  setIsLive,
  onRefresh,
  isRefreshing,
  healthy,
  activeTab,
  setActiveTab,
  onOpenCreateJob,
}) => {
  return (
    <header style={{
      borderBottom: '1px solid var(--border-color)',
      backgroundColor: 'var(--bg-secondary)',
      position: 'sticky',
      top: 0,
      zIndex: 40,
      padding: '0 1.75rem',
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'space-between',
      height: '56px',
    }}>
      {/* Brand & Tabs */}
      <div style={{ display: 'flex', alignItems: 'center', gap: '2rem', height: '100%' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.65rem' }}>
          <div style={{
            background: '#2a2a28',
            border: '1px solid var(--border-color)',
            width: '32px',
            height: '32px',
            borderRadius: '7px',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
          }}>
            <Server size={16} color="var(--text-muted)" strokeWidth={2} />
          </div>
          <div>
            <div style={{ fontSize: '0.9rem', fontWeight: 700, color: 'var(--text-main)', letterSpacing: '-0.01em' }}>
              Distributed Scheduler
            </div>
            <div style={{ fontSize: '0.68rem', color: 'var(--text-dim)', lineHeight: 1 }}>
              Step 7 Console
            </div>
          </div>
        </div>

        {/* Tab Buttons */}
        <nav style={{ display: 'flex', height: '100%', gap: '0' }}>
          {(['runs', 'jobs'] as const).map((tab) => (
            <button
              key={tab}
              onClick={() => setActiveTab(tab)}
              style={{
                display: 'flex',
                alignItems: 'center',
                gap: '6px',
                padding: '0 14px',
                height: '100%',
                fontSize: '0.8rem',
                fontWeight: 500,
                cursor: 'pointer',
                border: 'none',
                borderBottom: activeTab === tab ? '2px solid var(--text-main)' : '2px solid transparent',
                background: 'transparent',
                color: activeTab === tab ? 'var(--text-main)' : 'var(--text-muted)',
                transition: 'color 0.1s ease',
              }}
            >
              {tab === 'runs' ? <Activity size={14} /> : <Clock size={14} />}
              {tab === 'runs' ? 'Run History' : 'Jobs'}
            </button>
          ))}
        </nav>
      </div>

      {/* Right Controls */}
      <div style={{ display: 'flex', alignItems: 'center', gap: '0.6rem' }}>
        {/* Health status */}
        <div style={{
          display: 'flex',
          alignItems: 'center',
          gap: '5px',
          padding: '3px 9px',
          borderRadius: '4px',
          background: 'var(--bg-card)',
          border: '1px solid var(--border-color)',
          fontSize: '0.72rem',
          fontWeight: 500,
          color: healthy ? 'var(--accent-green)' : 'var(--accent-red)',
        }}>
          <span style={{
            width: '6px',
            height: '6px',
            borderRadius: '50%',
            backgroundColor: healthy ? 'var(--accent-green)' : 'var(--accent-red)',
            display: 'inline-block',
            animation: healthy ? 'blink 2.5s infinite' : 'none',
          }} />
          {healthy ? 'Healthy' : 'Unreachable'}
        </div>

        {/* Live polling toggle */}
        <button
          onClick={() => setIsLive(!isLive)}
          style={{
            display: 'flex',
            alignItems: 'center',
            gap: '5px',
            padding: '5px 10px',
            borderRadius: '5px',
            fontSize: '0.78rem',
            fontWeight: 500,
            cursor: 'pointer',
            border: '1px solid var(--border-color)',
            background: isLive ? '#1e2a1e' : 'var(--bg-card)',
            color: isLive ? 'var(--accent-green)' : 'var(--text-muted)',
          }}
        >
          <span style={{
            width: '5px',
            height: '5px',
            borderRadius: '50%',
            backgroundColor: isLive ? 'var(--accent-green)' : 'var(--text-dim)',
          }} />
          {isLive ? 'Live' : 'Paused'}
        </button>

        {/* Manual refresh */}
        <button
          onClick={onRefresh}
          disabled={isRefreshing}
          title="Refresh Data"
          style={{
            padding: '6px',
            borderRadius: '5px',
            border: '1px solid var(--border-color)',
            background: 'var(--bg-card)',
            color: 'var(--text-muted)',
            cursor: isRefreshing ? 'not-allowed' : 'pointer',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
          }}
        >
          <RefreshCw size={14} style={{ animation: isRefreshing ? 'spin 1s linear infinite' : 'none' }} />
        </button>

        {/* Create Job */}
        <button
          onClick={onOpenCreateJob}
          style={{
            display: 'flex',
            alignItems: 'center',
            gap: '5px',
            padding: '5px 12px',
            borderRadius: '5px',
            fontSize: '0.8rem',
            fontWeight: 600,
            cursor: 'pointer',
            border: '1px solid #3a3519',
            background: '#2a2710',
            color: 'var(--accent)',
          }}
        >
          + New Job
        </button>
      </div>
    </header>
  );
};
