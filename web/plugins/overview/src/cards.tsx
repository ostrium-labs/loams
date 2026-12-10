// The Overview's cards. Each is honest about its state: "Not running" when the
// local engine or stack is down, "Not reachable" with the reason when a read
// fails, numbers only when a read succeeded. Each links to its page.

import type {
  EngineState,
  ServerEntry,
} from '@loams/desktop/contracts';
import { Card, Stat, StatusTag } from '@loams/ui';
import type { ReactNode } from 'react';
import type { ConnectorCounts, DataSummary, Load, StreamsSummary } from './load.js';

type Tone = 'done' | 'progress' | 'planned' | 'failed';

export function OverviewCard({
  id,
  title,
  href,
  tag,
  children,
}: {
  id: string;
  title: string;
  href: string;
  tag?: { tone: Tone; label: string };
  children: ReactNode;
}) {
  return (
    <div data-card={id}>
      <Card title={title} actions={tag && <StatusTag status={tag.tone}>{tag.label}</StatusTag>}>
        <div className="flex flex-col gap-3">
          {children}
          <a
            className="text-body text-accent-fg no-underline"
            href={`#${href}`}
            aria-label={`Open ${title}`}
          >
            Open {title}
          </a>
        </div>
      </Card>
    </div>
  );
}

/** `Stats` collapses to one column in a card this narrow; two columns read better. */
const StatGrid = ({ children }: { children: ReactNode }) => (
  <div className="grid grid-cols-2 gap-2">{children}</div>
);

const Muted = ({ children }: { children: ReactNode }) => (
  <p className="text-body text-muted m-0">{children}</p>
);

/** Where a card reads from: `down` when the active server is the local engine and it is not ready. */
export interface Where {
  down: boolean;
  /** Undefined until the first engine state or server list arrives. */
  known: boolean;
}

/** The card body for a loader that may be down, loading or failed; `ok` renders the data. */
function Gate<T>({
  where,
  load,
  what,
  ok,
}: {
  where: Where;
  load: Load<T>;
  what: string;
  ok: (data: T) => ReactNode;
}): { tag: { tone: Tone; label: string }; body: ReactNode } {
  if (where.known && where.down) {
    return {
      tag: { tone: 'planned', label: 'Not running' },
      body: <Muted>The local engine is not running, so {what} cannot be read.</Muted>,
    };
  }
  if (!where.known || load.state === 'loading') {
    return { tag: { tone: 'progress', label: 'Loading' }, body: <Muted>Reading {what}…</Muted> };
  }
  if (load.state === 'error' && load.notServed) {
    return {
      tag: { tone: 'planned', label: 'Not on this server' },
      body: <Muted>This server does not serve {what}.</Muted>,
    };
  }
  if (load.state === 'error') {
    return {
      tag: { tone: 'failed', label: 'Not reachable' },
      body: (
        <Muted>
          Could not read {what}: {load.message}
        </Muted>
      ),
    };
  }
  return { tag: { tone: 'done', label: 'OK' }, body: ok(load.data) };
}

export function EngineCard({
  engine,
  active,
}: {
  engine: EngineState | undefined;
  active: ServerEntry | undefined;
}) {
  if (active && active.kind !== 'local') {
    return (
      <OverviewCard
        id="engine"
        title="Engine"
        href="/settings/servers"
        tag={{ tone: 'done', label: 'Connected' }}
      >
        <Muted>Connected to {active.name}.</Muted>
        <code className="font-mono text-small">{active.url}</code>
      </OverviewCard>
    );
  }
  if (!engine) {
    return (
      <OverviewCard
        id="engine"
        title="Engine"
        href="/settings/servers"
        tag={{ tone: 'progress', label: 'Loading' }}
      >
        <Muted>Reading engine state…</Muted>
      </OverviewCard>
    );
  }
  const tag: Record<EngineState['phase'], { tone: Tone; label: string }> = {
    stopped: { tone: 'planned', label: 'Not running' },
    starting: { tone: 'progress', label: 'Starting' },
    ready: { tone: 'done', label: 'Ready' },
    failed: { tone: 'failed', label: 'Failed' },
  };
  return (
    <OverviewCard id="engine" title="Engine" href="/settings/servers" tag={tag[engine.phase]}>
      {engine.phase === 'stopped' && <Muted>The local engine is not running.</Muted>}
      {engine.phase === 'starting' && <Muted>Starting (attempt {engine.attempt})…</Muted>}
      {engine.phase === 'failed' && <Muted>{engine.reason}</Muted>}
      {engine.phase === 'ready' && (
        <dl className="m-0 grid grid-cols-[6rem_1fr] gap-y-1 text-small">
          {(
            [
              ['HTTP', engine.url],
              ['Elasticsearch', engine.esUrl],
              ['Flight', engine.flightUrl],
            ] as [string, string][]
          ).map(([k, v]) => (
            <div key={k} className="contents">
              <dt className="text-muted">{k}</dt>
              <dd className={/* mono-ok: path */ 'm-0 font-mono truncate'} title={v}>
                {v}
              </dd>
            </div>
          ))}
        </dl>
      )}
    </OverviewCard>
  );
}

export function DataCard({ where, load }: { where: Where; load: Load<DataSummary> }) {
  const g = Gate({
    where,
    load,
    what: 'the collections',
    ok: (d) => (
      <StatGrid>
        <Stat label="Collections" value={d.collections} detail={`namespace ${d.namespace}`} />
      </StatGrid>
    ),
  });
  return (
    <OverviewCard id="data" title="Data" href="/data" tag={g.tag}>
      {g.body}
    </OverviewCard>
  );
}

export function StreamsCard({ where, load }: { where: Where; load: Load<StreamsSummary> }) {
  const g = Gate({
    where,
    load,
    what: 'streams and links',
    ok: (d) => (
      <>
        <StatGrid>
          <Stat label="Streams" value={d.streams} />
          <Stat label="Links" value={d.links} />
          <div className="col-span-2 grid">
            <Stat
              label="Max link lag"
              value={d.maxLag ? d.maxLag.records.toLocaleString() : '0'}
              detail={d.maxLag && d.maxLag.records > 0 ? d.maxLag.link : 'records'}
            />
          </div>
        </StatGrid>
        {d.unregistered > 0 && (
          <Muted>
            {d.unregistered} {d.unregistered === 1 ? 'link is' : 'links are'} unregistered.
          </Muted>
        )}
      </>
    ),
  });
  return (
    <OverviewCard id="streams" title="Streams" href="/streams" tag={g.tag}>
      {g.body}
    </OverviewCard>
  );
}

export function ConnectorsCard({ load }: { load: Load<ConnectorCounts> }) {
  let tag: { tone: Tone; label: string } = { tone: 'progress', label: 'Loading' };
  let body: ReactNode = <Muted>Reading the catalog…</Muted>;
  if (load.state === 'error') {
    tag = { tone: 'failed', label: 'Unavailable' };
    body = <Muted>Could not read the connector catalog: {load.message}</Muted>;
  } else if (load.state === 'ok') {
    tag = { tone: 'done', label: `${load.data.total} in catalog` };
    body = (
      <StatGrid>
        <Stat label="Preview" value={load.data.preview} />
        <Stat label="Planned" value={load.data.planned} />
      </StatGrid>
    );
  }
  return (
    <OverviewCard id="connectors" title="Connectors" href="/connectors" tag={tag}>
      {body}
    </OverviewCard>
  );
}
