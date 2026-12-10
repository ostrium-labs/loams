import { createRouterTransport } from '@connectrpc/connect';
import type { EngineState } from '@loams/desktop/contracts';
import { collection } from '@loams/proto';
import { SlotProvider, SlotRegistry } from '@loams/slots';
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it } from 'vite-plus/test';
import {
  ConnectorsCard,
  DataCard,
  EngineCard,
  StreamsCard,
} from '../src/cards.js';
import { loadStreams, type Net, NotServedError, useLoad } from '../src/load.js';
import { OverviewPage } from '../src/overview-page.js';
import { fakeDesktop } from './fake.js';

afterEach(cleanup);

const ready: EngineState = {
  phase: 'ready',
  url: 'http://127.0.0.1:8080',
  esUrl: 'http://127.0.0.1:9200',
  flightUrl: 'grpc://127.0.0.1:50051',
  pid: 1,
};
const up = { known: true, down: false };
const down = { known: true, down: true };
const card = (id: string) => document.querySelector(`[data-card="${id}"]`) as HTMLElement;

describe('overview cards', () => {
  it('overview_cards_each_state', () => {
    const local = { id: 'local', name: 'This computer', kind: 'local' as const, url: 'x' };
    const demo = { id: 'demo', name: 'Demo', kind: 'demo' as const, url: 'http://d' };

    // Engine: every phase, and a remote server.
    for (const [engine, text] of [
      [{ phase: 'stopped' }, 'Not running'],
      [{ phase: 'starting', attempt: 2 }, 'Starting'],
      [{ phase: 'failed', reason: 'port busy', logPath: '/l' }, 'Failed'],
      [ready, 'Ready'],
    ] as [EngineState, string][]) {
      const { unmount } = render(<EngineCard engine={engine} active={local} />);
      expect(within(card('engine')).getByText(text)).toBeTruthy();
      unmount();
    }
    render(<EngineCard engine={{ phase: 'stopped' }} active={demo} />);
    expect(screen.getByText('Connected to Demo.')).toBeTruthy();
    cleanup();

    // Data and Streams: not running, loading, error, ok.
    render(<DataCard where={down} load={{ state: 'loading' }} />);
    expect(screen.getByText('Not running')).toBeTruthy();
    expect(screen.getByText(/local engine is not running/)).toBeTruthy();
    cleanup();
    render(<DataCard where={up} load={{ state: 'error', message: 'refused' }} />);
    expect(screen.getByText('Not reachable')).toBeTruthy();
    expect(screen.getByText(/refused/)).toBeTruthy();
    cleanup();
    render(
      <>
        <DataCard
          where={up}
          load={{ state: 'ok', data: { namespace: 'default', collections: 7 } }}
        />
        <StreamsCard
          where={up}
          load={{
            state: 'ok',
            data: {
              streams: 3,
              links: 2,
              maxLag: { records: 1234, link: 'orders-to-pg' },
              unregistered: 1,
            },
          }}
        />
      </>,
    );
    expect(within(card('data')).getByText('7')).toBeTruthy();
    expect(within(card('streams')).getByText('1,234')).toBeTruthy();
    expect(within(card('streams')).getByText('orders-to-pg')).toBeTruthy();
    expect(within(card('streams')).getByText('1 link is unregistered.')).toBeTruthy();
    cleanup();

    // Connectors.
    render(
      <ConnectorsCard load={{ state: 'ok', data: { total: 120, preview: 14, planned: 90 } }} />,
    );
    expect(within(card('connectors')).getByText('14')).toBeTruthy();
    expect(within(card('connectors')).getByText('90')).toBeTruthy();
    cleanup();
  });
});

describe('overview loaders', () => {
  const json = (body: unknown) => new Response(JSON.stringify(body), { status: 200 });

  it('a server without the streams API is not served, not unreachable', async () => {
    const net: Net = {
      baseUrl: 'http://x',
      fetch: async () =>
        new Response(JSON.stringify({ code: 'unimplemented', message: 'method not found' }), {
          status: 404,
        }),
    };
    await expect(loadStreams(net)).rejects.toBeInstanceOf(NotServedError);
    render(<StreamsCard where={up} load={{ state: 'error', message: 'x', notServed: true }} />);
    expect(screen.getByText('Not on this server')).toBeTruthy();
    expect(screen.getByText('This server does not serve streams and links.')).toBeTruthy();
    cleanup();
  });

  it('streams_hide_internal_and_find_max_lag', async () => {
    const net: Net = {
      baseUrl: 'http://x',
      fetch: async (url) => {
        const u = String(url);
        if (u.endsWith('/streams')) {
          return json({ streams: [{ name: 'orders' }, { name: '_collection.a' }] });
        }
        if (u.endsWith('/links')) {
          return json({
            links: [
              { name: 'a', status: 'running' },
              { name: 'b', status: 'unregistered' },
              { name: '_collection.a.v', status: 'running' },
            ],
          });
        }
        if (u.endsWith('/links/a')) return json({ lag: [{ partition: 0, records: 5 }] });
        if (u.endsWith('/links/b')) {
          return json({
            lag: [
              { partition: 0, records: 2 },
              { partition: 1, records: 90 },
            ],
          });
        }
        return new Response('no', { status: 404 });
      },
    };
    expect(await loadStreams(net)).toEqual({
      streams: 1,
      links: 2,
      maxLag: { records: 90, link: 'b' },
      unregistered: 1,
    });
  });

});

describe('overview page', () => {
  const fetched: string[] = [];
  const transport = createRouterTransport(({ service }) => {
    service(collection.CollectionService, {
      listCollections: () => ({ collections: [{ name: 'a' }, { name: 'b' }] }),
    });
  });
  const net: Net = {
    baseUrl: 'http://x',
    fetch: async (url) => {
      const u = String(url);
      fetched.push(u);
      return new Response(JSON.stringify({ streams: [{ name: 's' }], links: [] }));
    },
  };
  const page = (d: ReturnType<typeof fakeDesktop>['api']) => (
    <SlotProvider registry={new SlotRegistry()}>
      <OverviewPage desktop={d} transport={transport} net={net} />
    </SlotProvider>
  );

  it('local_engine_stopped_says_not_running_and_reads_nothing', async () => {
    const { api } = fakeDesktop({ engine: { phase: 'stopped' } });
    fetched.length = 0;
    render(page(api));
    await waitFor(() => expect(within(card('engine')).getByText('Not running')).toBeTruthy());
    for (const id of ['data', 'streams']) {
      expect(within(card(id)).getByText('Not running')).toBeTruthy();
    }
    expect(fetched).toEqual([]);
  });

  it('ready_engine_reads_every_card', async () => {
    const { api } = fakeDesktop({ engine: ready });
    render(page(api));
    await waitFor(() => expect(within(card('data')).getByText('2')).toBeTruthy());
    await waitFor(() => expect(within(card('streams')).getByText('Max link lag')).toBeTruthy());
    expect(within(card('connectors')).getByText('Preview')).toBeTruthy();
    // The live dashboard sits above the cards, on sample data until a server API exists.
    expect(screen.getByRole('heading', { name: 'Activity' })).toBeTruthy();
    expect(screen.getAllByText('Sample data')).not.toHaveLength(0);
  });

  it('refresh_re_reads_everything_and_keeps_data_on_screen', async () => {
    const { api, calls } = fakeDesktop({ engine: ready });
    fetched.length = 0;
    render(page(api));
    await waitFor(() => expect(within(card('streams')).getByText('Max link lag')).toBeTruthy());
    const before = { fetched: fetched.length, calls: calls.length };
    fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
    // No flash to Loading: the numbers stay while the reads run.
    expect(within(card('data')).getByText('2')).toBeTruthy();
    // Scoped to the status cards: the live section above loads on its own.
    const cards = document.querySelector('.lc-cards') as HTMLElement;
    expect(within(cards).queryByText('Loading')).toBeNull();
    await waitFor(() => expect(fetched.length).toBeGreaterThan(before.fetched));
    await waitFor(() => expect(calls.length).toBeGreaterThan(before.calls));
    expect(calls.filter((c) => c === 'connectors.catalog')).toHaveLength(2);
  });

  it('remote_server_reads_search_and_stream_status', async () => {
    const { api } = fakeDesktop({ engine: ready, active: 'demo' });
    render(page(api));
    await waitFor(() => expect(within(card('engine')).getByText('Connected')).toBeTruthy());
    await waitFor(() => expect(within(card('data')).getByText('2')).toBeTruthy());
    await waitFor(() => expect(within(card('streams')).getByText('Max link lag')).toBeTruthy());
  });
});

describe('useLoad', () => {
  it('keeps_data_for_the_same_scope_and_drops_it_when_the_server_changes', async () => {
    let release: (v: string) => void = () => undefined;
    const fn = () =>
      new Promise<string>((r) => {
        release = r;
      });
    const Probe = ({ k, scope }: { k: number; scope: string }) => {
      const v = useLoad(fn, k, true, scope);
      return <p data-testid="v">{v.state === 'ok' ? v.data : v.state}</p>;
    };
    const { rerender } = render(<Probe k={1} scope="a" />);
    await act(async () => release('from-a'));
    expect(screen.getByTestId('v').textContent).toBe('from-a');
    rerender(<Probe k={2} scope="a" />); // refresh, same server
    expect(screen.getByTestId('v').textContent).toBe('from-a');
    await act(async () => release('from-a-2'));
    rerender(<Probe k={3} scope="b" />); // another server
    expect(screen.getByTestId('v').textContent).toBe('loading');
  });
});
