import { useEffect, useState } from 'react';

export interface WorkerMetric {
  worker_id: string;
  status: 'idle' | 'busy' | string;
  cpu_percent: number;
  ram_percent: number;
  avx2: boolean;
  last_seen: number;
}

export interface ClusterMetric {
  cluster_id: string;
  host_id: string;
  max_slots: number;
  active_workers: number;
  workers: WorkerMetric[];
}

interface WorkersApiResponse {
  clusters: ClusterMetric[];
}

const MAX_POINTS = 20;

function CpuGraph({ points, busy }: { points: number[]; busy: boolean }) {
  const width = 280;
  const height = 96;
  const padX = 6;
  const padY = 8;
  const innerW = width - padX * 2;
  const innerH = height - padY * 2;

  const series = points.length > 0 ? points : [0];
  const stepX = series.length > 1 ? innerW / (MAX_POINTS - 1) : 0;
  const startOffset = (MAX_POINTS - series.length) * (innerW / (MAX_POINTS - 1));

  const coords = series.map((val, idx) => {
    const clamped = Math.max(0, Math.min(100, val));
    const x = padX + (series.length > 1 ? startOffset + idx * stepX : innerW);
    const y = padY + innerH - (clamped / 100) * innerH;
    return { x, y, val: clamped };
  });

  const linePath = coords.map((p, i) => `${i === 0 ? 'M' : 'L'} ${p.x.toFixed(1)} ${p.y.toFixed(1)}`).join(' ');
  const areaPath =
    coords.length > 1
      ? `${linePath} L ${coords[coords.length - 1].x.toFixed(1)} ${(padY + innerH).toFixed(1)} L ${coords[0].x.toFixed(1)} ${(padY + innerH).toFixed(1)} Z`
      : '';

  const stroke = busy ? '#7657f6' : '#34b888';
  const fill = busy ? 'rgba(118, 87, 246, 0.14)' : 'rgba(52, 184, 136, 0.14)';
  const latest = coords[coords.length - 1];

  return (
    <div className="cpu-graph-wrap">
      <svg viewBox={`0 0 ${width} ${height}`} className="cpu-graph" role="img" aria-label="Worker CPU usage graph">
        <line x1={padX} y1={padY} x2={width - padX} y2={padY} className="graph-grid" />
        <line x1={padX} y1={padY + innerH / 2} x2={width - padX} y2={padY + innerH / 2} className="graph-grid" />
        <line x1={padX} y1={padY + innerH} x2={width - padX} y2={padY + innerH} className="graph-grid" />
        {areaPath && <path d={areaPath} fill={fill} />}
        {coords.length > 1 && <path d={linePath} fill="none" stroke={stroke} strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round" />}
        <circle cx={latest.x} cy={latest.y} r="3.8" fill={stroke} />
      </svg>
      <div className="graph-axis">
        <span>100%</span>
        <span>50%</span>
        <span>0%</span>
      </div>
    </div>
  );
}

export function WorkersMetricsPanel() {
  const [clusters, setClusters] = useState<ClusterMetric[]>([]);
  const [history, setHistory] = useState<Record<string, number[]>>({});
  const [offline, setOffline] = useState(false);

  useEffect(() => {
    let cancelled = false;

    async function fetchWorkers() {
      try {
        const res = await fetch('/api/workers');
        if (!res.ok) throw new Error('Gateway unavailable');
        const data: WorkersApiResponse = await res.json();
        if (cancelled) return;

        const nextClusters = data.clusters ?? [];
        setClusters(nextClusters);
        setOffline(false);

        setHistory(prev => {
          const updated: Record<string, number[]> = { ...prev };
          const activeIds = new Set<string>();
          for (const cluster of nextClusters) {
            for (const w of cluster.workers) {
              activeIds.add(w.worker_id);
              const prevSeries = updated[w.worker_id] ?? [];
              updated[w.worker_id] = [...prevSeries, w.cpu_percent].slice(-MAX_POINTS);
            }
          }
          // Prune stale workers no longer reported
          for (const key of Object.keys(updated)) {
            if (!activeIds.has(key)) delete updated[key];
          }
          return updated;
        });
      } catch {
        if (!cancelled) setOffline(true);
      }
    }

    fetchWorkers();
    const timer = window.setInterval(fetchWorkers, 1500);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, []);

  const totalActive = clusters.reduce((sum, c) => sum + c.workers.length, 0);
  const totalSlots = clusters.reduce((sum, c) => sum + Math.max(c.max_slots, c.workers.length), 0);

  return (
    <section className="panel metrics-panel" aria-label="Live worker metrics">
      <div className="panel-heading">
        <div>
          <h2>Worker Metrics</h2>
          <p>Live CPU usage and busy status across discovered clusters (updates every 3 s)</p>
        </div>
        <span className="step">
          {offline ? 'OFFLINE' : `${totalActive} / ${totalSlots || totalActive} ACTIVE`}
        </span>
      </div>

      {clusters.length === 0 || totalActive === 0 ? (
        <div className="metrics-empty">
          <p>
            {offline
              ? 'Cannot reach FastAPI gateway at /api/workers.'
              : 'No active workers reporting yet. Start a worker container to see live CPU graphs.'}
          </p>
        </div>
      ) : (
        <div className="clusters-list">
          {clusters.map(cluster => (
            <div key={`${cluster.cluster_id}-${cluster.host_id}`} className="cluster-group">
              <div className="cluster-header">
                <strong>{cluster.cluster_id}</strong>
                <span>
                  Host: {cluster.host_id} · {cluster.workers.length} / {Math.max(cluster.max_slots, cluster.workers.length)} slots
                </span>
              </div>

              <div className="workers-grid">
                {cluster.workers.map(worker => {
                  const isBusy = worker.status.toLowerCase() === 'busy';
                  const points = history[worker.worker_id] ?? [worker.cpu_percent];
                  return (
                    <div key={worker.worker_id} className={`worker-card ${isBusy ? 'is-busy' : 'is-idle'}`}>
                      <div className="worker-card-top">
                        <div>
                          <h3>{worker.worker_id}</h3>
                          <span className="worker-meta">
                            RAM {worker.ram_percent.toFixed(1)}% · {worker.avx2 ? 'AVX2' : 'No AVX2'}
                          </span>
                        </div>
                        <span className={`worker-badge ${isBusy ? 'busy' : 'idle'}`}>
                          <i /> {isBusy ? 'BUSY' : 'IDLE'}
                        </span>
                      </div>

                      <div className="worker-cpu-readout">
                        <span className="cpu-value">{worker.cpu_percent.toFixed(1)}%</span>
                        <span className="cpu-label">CPU load</span>
                      </div>

                      <CpuGraph points={points} busy={isBusy} />
                    </div>
                  );
                })}
              </div>
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
