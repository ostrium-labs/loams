import type { Transport } from '@connectrpc/connect';
import type { LoamsDesktopApi, ServerEntry } from '@loams/desktop/contracts';
import { Slot } from '@loams/slots';
import { Button, StaggerItem, StaggerList } from '@loams/ui';
import { useEffect, useMemo, useState } from 'react';
import {
  ConnectorsCard,
  DataCard,
  EngineCard,
  StreamsCard,
  type Where,
} from './cards.js';
import { LiveDashboard } from './live/live-dashboard.js';
import { mockOverviewMetrics } from './live/mock.js';
import type { OverviewMetricsClient } from './live/types.js';
import { loadConnectors, loadData, loadStreams, type Net, useLoad } from './load.js';

function useEngine(desktop: LoamsDesktopApi) {
  const [engine, setEngine] = useState<Awaited<ReturnType<LoamsDesktopApi['engine']['state']>>>();
  useEffect(() => {
    let live = true;
    const off = desktop.engine.onState((s) => live && setEngine(s));
    desktop.engine
      .state()
      .then((s) => live && setEngine((c) => c ?? s))
      .catch(() => undefined);
    return () => {
      live = false;
      off();
    };
  }, [desktop]);
  return engine;
}

function useActiveServer(desktop: LoamsDesktopApi): { active?: ServerEntry; known: boolean } {
  const [v, setV] = useState<{ active?: ServerEntry; known: boolean }>({ known: false });
  useEffect(() => {
    let live = true;
    desktop.servers
      .list()
      .then(({ servers, activeId }) => {
        if (live) setV({ active: servers.find((s) => s.id === activeId), known: true });
      })
      .catch(() => live && setV({ known: true }));
    return () => {
      live = false;
    };
  }, [desktop]);
  return v;
}

/** `/`: the grid of status cards, then any `environment.overview.card` entries other plugins add. */
export function OverviewPage({
  desktop,
  transport,
  net,
  metrics,
}: {
  desktop: LoamsDesktopApi;
  transport: Transport;
  net: Net;
  /** Live metrics, deployments, alerts and topology. Fixtures until a server API exists. */
  metrics?: OverviewMetricsClient;
}) {
  const [tick, setTick] = useState(0);
  const liveClient = useMemo(() => metrics ?? mockOverviewMetrics(), [metrics]);
  const engine = useEngine(desktop);
  const { active, known: serverKnown } = useActiveServer(desktop);
  const where: Where = {
    known: serverKnown && (active?.kind !== 'local' || engine !== undefined),
    down: active?.kind === 'local' && engine?.phase !== 'ready',
  };
  // Re-read when the engine changes phase, the user hits Refresh, or the server changes.
  const key = `${engine?.phase}:${active?.id}:${tick}`;
  const live = where.known && !where.down;
  const data = useLoad(() => loadData(transport), key, live, active?.id);
  const streams = useLoad(() => loadStreams(net), key, live, active?.id);
  const connectors = useLoad(() => loadConnectors(desktop), tick);

  return (
    <div className="lc-page">
      <header className="lc-page-head flex items-start justify-between gap-4">
        <div>
          <h1>Overview</h1>
          <p>{active ? `${active.name}: ` : ''}what is running, and what it holds.</p>
        </div>
        <Button size="sm" onClick={() => setTick((t) => t + 1)}>
          Refresh
        </Button>
      </header>
      <LiveDashboard client={liveClient} />
      <h2>Status</h2>
      <StaggerList as="div" className="lc-cards">
        <StaggerItem as="div" index={0}>
          <EngineCard engine={engine} active={active} />
        </StaggerItem>
        <StaggerItem as="div" index={1}>
          <DataCard where={where} load={data} />
        </StaggerItem>
        <StaggerItem as="div" index={2}>
          <StreamsCard where={where} load={streams} />
        </StaggerItem>
        <StaggerItem as="div" index={3}>
          <ConnectorsCard load={connectors} />
        </StaggerItem>
        <Slot name="environment.overview.card" props={{}} />
      </StaggerList>
    </div>
  );
}
