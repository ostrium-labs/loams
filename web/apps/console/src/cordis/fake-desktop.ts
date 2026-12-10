// DEV ONLY: an in-browser fake of the Electron preload's `LoamsDesktopApi`,
// so the desktop edition can be previewed at `<base>?desktop`
// (main.tsx loads this behind `import.meta.env.DEV`; it must never reach a
// production bundle, and main.test.ts checks the guard).
//
// NOTE FOR LATER TASKS: each desktop plugin task that adds a namespace to
// LoamsDesktopApi (factory, update, shell, ...) also adds plausible fake data
// for it here, so the preview keeps working. Namespaces without data yet
// return empty or "unconfigured" results.

import { parseThemeChoice } from '@loams/console-host/theme';
import type {
  ChatApproval,
  ChatEvent,
  ChatPart,
  ChatProviderId,
  ChatProviderInfo,
  ChatRecord,
  ChatSummary,
  ChatView,
  ConnectorDetail,
  ConnectorSummary,
  EngineState,
  IpcResult,
  LoamsDesktopApi,
  ServerEntry,
  StackId,
  StackState,
  TransferJob,
  TransferSnapshot,
  UpdateState,
} from '@loams/desktop/contracts';
import { validateConfig } from '@loams/desktop/validate';
import { createMockAgentdApi } from '@loams/plugin-desktop-agentd';
import { installFakeAgentd } from './fake-agentd.js';

// The generated connector catalog (apps/desktop-electron/scripts/connectors-catalog.mjs), the same
// JSON the desktop app serves. Loaded lazily and only here, so it never reaches a production bundle.
const catalogFiles = import.meta.glob(
  '../../../../../apps/desktop-electron/resources/connectors.json',
  {
    import: 'default',
  },
) as Record<
  string,
  () => Promise<{ connectors: ConnectorSummary[]; details: Record<string, ConnectorDetail> }>
>;
let catalogJson: ReturnType<(typeof catalogFiles)[string]> | undefined;
function previewCatalog() {
  const load = Object.values(catalogFiles)[0];
  if (!load) {
    return Promise.reject(
      new Error(
        'The connector catalog is not built in this preview. The dev server builds it on ' +
          'start; if that failed, run `pnpm --filter @loams/desktop catalog` and reload.',
      ),
    );
  }
  catalogJson ??= load();
  return catalogJson;
}

const STORE = 'loams.fake-desktop.servers';
const ok: IpcResult<void> = { ok: true, value: undefined };

interface Saved {
  servers: ServerEntry[];
  activeId: string;
}

function initial(): Saved {
  return {
    servers: [
      { id: 'local', name: 'This computer', kind: 'local', url: globalThis.location.origin },
      { id: 'demo', name: 'Demo', kind: 'demo', url: 'http://127.0.0.1:8090' },
    ],
    activeId: 'demo',
  };
}

function load(): Saved {
  try {
    const raw = JSON.parse(localStorage.getItem(STORE) ?? 'null') as Saved | null;
    if (raw && Array.isArray(raw.servers) && raw.servers.some((s) => s.id === raw.activeId)) {
      return raw;
    }
  } catch {
    // Blocked storage or a stale shape: start from the defaults.
  }
  return initial();
}

function save(s: Saved) {
  try {
    localStorage.setItem(STORE, JSON.stringify(s));
  } catch {
    // Not persisted; the preview still works for this page load.
  }
}

const readyState = (): Extract<EngineState, { phase: 'ready' }> => ({
  phase: 'ready',
  url: 'http://127.0.0.1:8080',
  esUrl: 'http://127.0.0.1:9200',
  flightUrl: 'grpc://127.0.0.1:50051',
  pid: 4242,
});

export function createFakeDesktop(): LoamsDesktopApi {
  // Studio's daemon: a fake Connect agentd behind the desktop's agentd route (SD1 Task 17).
  installFakeAgentd();
  const data = load();
  let engine: EngineState = readyState();
  const listeners = new Set<(state: EngineState) => void>();
  const setEngine = (s: EngineState) => {
    engine = s;
    for (const l of listeners) l(s);
  };
  const later = (ms: number, fn: () => void) => globalThis.setTimeout(fn, ms);

  return {
    version: '0.1.0',
    platform: 'linux',
    // Transfers (design 85): one resumed upload and one followed run, no sidecar.
    transfers: fakeTransfers(),
    // The preload passes the saved choice; the dev preview keeps it in local storage.
    theme: {
      initial: parseThemeChoice(localStorage.getItem('loams-theme')),
      set: async () => {},
    },
    servers: {
      list: async () => ({ servers: [...data.servers], activeId: data.activeId }),
      add: async (e) => {
        if (!/^https:\/\//.test(e.url) && !/^http:\/\/(127\.0\.0\.1|localhost)/.test(e.url)) {
          return {
            ok: false,
            code: 'insecure_url',
            message: 'Remote servers must use https:// (http is allowed for localhost only).',
          };
        }
        const entry: ServerEntry = { ...e, id: `srv_${Date.now().toString(36)}` };
        data.servers = [...data.servers, entry];
        save(data);
        return { ok: true, value: entry };
      },
      remove: async (id) => {
        if (id === data.activeId) {
          return { ok: false, code: 'active', message: 'Switch to another server first.' };
        }
        data.servers = data.servers.filter((s) => s.id !== id);
        save(data);
        return ok;
      },
      activate: async (id) => {
        if (!data.servers.some((s) => s.id === id)) {
          return { ok: false, code: 'not_found', message: 'No such server.' };
        }
        data.activeId = id;
        save(data);
        later(0, () => globalThis.location.reload());
        return ok;
      },
    },
    engine: {
      state: async () => engine,
      start: async () => {
        setEngine({ phase: 'starting', attempt: 1 });
        later(900, () => setEngine(readyState()));
      },
      stop: async () => setEngine({ phase: 'stopped' }),
      openLogs: async () => undefined,
      onState: (cb) => {
        listeners.add(cb);
        return () => void listeners.delete(cb);
      },
    },
    shell: {
      openExternal: async (url) => {
        globalThis.open(url, '_blank', 'noopener');
        return ok;
      },
      notify: async () => undefined,
      clipboardWrite: async (text) => {
        await navigator.clipboard?.writeText(text).catch(() => undefined);
      },
      onNavigate: () => () => undefined,
      takePendingNavigation: async () => null,
      // No OS dialog in a browser preview: a prompt stands in for the folder picker.
      pickFolder: async (title) => globalThis.prompt(title ?? 'Folder path', '~/src/new-project'),
      setBadge: async () => undefined,
      // No splash in a browser preview.
      ready: async () => {},
      // No application menu in a browser preview.
      onCommand: () => () => undefined,
      // A browser tab has no native window chrome to go fullscreen.
      onFullscreen: () => () => undefined,
    },
    // Studio's editor hand-off (SD1 Task 28): a browser preview cannot start an editor.
    studio: {
      openInEditor: async () => ({
        ok: false,
        code: 'preview',
        message: 'Editors open from the desktop app, not from the preview.',
      }),
      editor: async () => ({ editor: 'vscode' }),
      setEditor: async () => ok,
      chooseEditorCommand: async () => ({
        ok: false,
        code: 'preview',
        message: 'The preview cannot pick a program.',
      }),
      setNotifications: async () => ok,
    },
    connectors: {
      catalog: async () => (await previewCatalog()).connectors,
      get: async (id) => {
        const d = Object.hasOwn((await previewCatalog()).details, id)
          ? (await previewCatalog()).details[id]
          : undefined;
        return d
          ? { ok: true, value: d }
          : { ok: false, code: 'not_found', message: `No connector "${id}".` };
      },
      saveYaml: async (name, text) => {
        // The preview has no save dialog: download the file instead.
        const url = URL.createObjectURL(new Blob([text], { type: 'text/yaml' }));
        const a = document.createElement('a');
        a.href = url;
        a.download = `${name}.yaml`;
        a.click();
        URL.revokeObjectURL(url);
        return { ok: true, value: { saved: true } };
      },
      validate: async (id, config) => {
        const all = (await previewCatalog()).details;
        const d = Object.hasOwn(all, id) ? all[id] : undefined;
        const secrets =
          d && Array.isArray(d.manifest.secrets) ? (d.manifest.secrets as string[]) : [];
        return d
          ? { ok: true, value: validateConfig(d.schema, config, secrets) }
          : { ok: false, code: 'not_found', message: `No connector "${id}".` };
      },
    },
    update: previewUpdate(),
    stacks: previewStacks(),
    chat: createFakeChat(),
    // DD1: the agent daemon's panel, against the plugin's fixture mock.
    agentd: createMockAgentdApi({ running: true, background: 'off' }).api,
    // FAKE sample data for previews; no database is contacted.
  };
}

/** The preview's stacks: Postgres running, MySQL (dev) stopped, TiKV without a runtime. Start and stop work. */
function previewStacks(): LoamsDesktopApi['stacks'] {
  const states: Record<StackId, StackState> = {
    postgres: {
      phase: 'running',
      services: [{ name: 'postgres', state: 'running', ports: ['127.0.0.1:5432'] }],
    },
    wesql: { phase: 'stopped' },
    tikv: { phase: 'unavailable', reason: 'no_container_runtime' },
  };
  // `?pgmismatch` previews the postgres stack holding Postgres 16 data (PG2 R2.2).
  if (/[?&]pgmismatch\b/.test(globalThis.location?.search ?? '')) {
    states.postgres = {
      phase: 'error',
      code: 'pg_major_mismatch',
      message:
        'Your local Postgres data was made with Postgres 16, and this version of Loams runs ' +
        'Postgres 17, which cannot open it. Use "Reset local Postgres data" to delete the local ' +
        'data and start again, or keep it by staying on the older Loams.',
    };
  }
  // `?noruntime` previews the install guidance on every stack.
  if (/[?&]noruntime\b/.test(globalThis.location?.search ?? '')) {
    for (const id of ['postgres', 'wesql'] as const) {
      states[id] = { phase: 'unavailable', reason: 'no_container_runtime' };
    }
  }
  const listeners = new Set<(id: StackId, s: StackState) => void>();
  const set = (id: StackId, s: StackState) => {
    states[id] = s;
    for (const l of listeners) l(id, s);
  };
  return {
    state: async (id) => states[id],
    start: async (id) => {
      if (states[id].phase === 'unavailable') {
        return { ok: false, code: 'unavailable', message: 'no_container_runtime' };
      }
      set(id, { phase: 'starting' });
      globalThis.setTimeout(
        () =>
          set(id, {
            phase: 'running',
            services: [{ name: id, state: 'running', ports: ['127.0.0.1:0'] }],
          }),
        800,
      );
      return ok;
    },
    stop: async (id) => {
      set(id, { phase: 'stopped' });
      return ok;
    },
    // The preview has no native dialog: the reset is confirmed and the data "deleted".
    reset: async (id) => {
      set(id, { phase: 'stopped' });
      return ok;
    },
    onState: (cb) => {
      listeners.add(cb);
      return () => void listeners.delete(cb);
    },
    openLogs: async () => ok,
  };
}

// ---- chat (D675): a scripted fake provider so the agent panel can be previewed ----

const FAKE_PROVIDERS: ChatProviderInfo[] = [
  ['anthropic', 'Anthropic', 'anthropic', 'https://api.anthropic.com', 'claude-sonnet-5-5', true],
  ['deepseek', 'DeepSeek', 'openai', 'https://api.deepseek.com/v1', 'deepseek-chat', true],
  ['openai', 'OpenAI', 'openai', 'https://api.openai.com/v1', 'gpt-5', true],
  ['ollama', 'Ollama', 'openai', 'http://127.0.0.1:11434/v1', 'llama3.1', false],
].map(([id, label, kind, baseUrl, model, needsKey]) => ({
  id: id as ChatProviderId,
  label: label as string,
  kind: kind as 'anthropic' | 'openai',
  baseUrl: baseUrl as string,
  model: model as string,
  defaultModel: model as string,
  needsKey: needsKey as boolean,
  // The preview pretends Anthropic has a key; no key is ever stored.
  hasKey: id === 'anthropic',
  configured: id === 'anthropic' || !needsKey,
  persistent: true,
  ...(kind === 'anthropic' ? { fallback: false } : {}),
}));

function createFakeChat(): LoamsDesktopApi['chat'] {
  const chats = new Map<string, ChatRecord>();
  const listeners = new Set<(e: ChatEvent) => void>();
  const running = new Map<
    string,
    {
      ctl: AbortController;
      pending: Map<
        string,
        { call: ChatView['pending'][number]; resolve: (d: ChatApproval) => void }
      >;
    }
  >();
  const emit = (e: ChatEvent) => {
    for (const l of listeners) l(e);
  };
  const summary = (c: ChatRecord): ChatSummary => ({
    id: c.id,
    title: c.title,
    createdAt: c.createdAt,
    updatedAt: c.updatedAt,
    provider: c.provider,
    model: c.model,
  });
  const sleep = (ms: number, signal: AbortSignal) =>
    new Promise<void>((resolve, reject) => {
      const t = globalThis.setTimeout(resolve, ms);
      signal.addEventListener('abort', () => {
        globalThis.clearTimeout(t);
        reject(new Error('aborted'));
      });
    });
  const notFound = { ok: false as const, code: 'not_found', message: 'Unknown chat' };

  async function script(chat: ChatRecord, text: string, signal: AbortSignal): Promise<void> {
    const run = running.get(chat.id);
    const chatId = chat.id;
    const usage = { inputTokens: 0, outputTokens: 0 };
    const assistant: ChatPart[] = [];
    const stream = async (words: string) => {
      let acc = '';
      for (const w of words.split(/(?<= )/)) {
        await sleep(35, signal);
        acc += w;
        emit({ kind: 'delta', chatId, text: w });
      }
      assistant.push({ type: 'text', text: acc });
    };
    const tool = async (name: string, args: unknown, risk: 'read' | 'write', result: unknown) => {
      const callId = `call_${Math.random().toString(36).slice(2, 10)}`;
      const needsApproval = risk === 'write' && !chat.alwaysAllow.includes(name);
      assistant.push({ type: 'tool_use', id: callId, name, input: args });
      emit({ kind: 'tool_call', chatId, callId, tool: name, args, risk, needsApproval });
      let ok = true;
      let out = JSON.stringify(result, null, 2);
      if (needsApproval && run) {
        const decision = await new Promise<ChatApproval>((resolve, reject) => {
          run.pending.set(callId, { call: { callId, tool: name, args, risk }, resolve });
          signal.addEventListener('abort', () => reject(new Error('aborted')));
        });
        run.pending.delete(callId);
        if (decision === 'always') chat.alwaysAllow.push(name);
        if (decision === 'deny') {
          ok = false;
          out = 'The user denied this action.';
        }
      }
      await sleep(400, signal);
      chat.messages.push({ role: 'assistant', content: assistant.splice(0), at: Date.now() });
      chat.messages.push({
        role: 'user',
        content: [
          { type: 'tool_result', toolUseId: callId, text: out, ...(ok ? {} : { isError: true }) },
        ],
        at: Date.now(),
      });
      emit({ kind: 'tool_result', chatId, callId, ok, text: out });
      usage.inputTokens += 900;
      usage.outputTokens += 60;
    };

    emit({
      kind: 'thinking',
      chatId,
      text: 'The user asked about their data; list the collections first.',
    });
    await stream('Let me look at the collections in **default**. ');
    await tool('collections_list', { namespace: 'default' }, 'read', [
      { name: 'docs', documents: 1240 },
      { name: 'tickets', documents: 318 },
    ]);
    if (/create|promise|write|approve/i.test(text)) {
      await stream('I will create a durable promise for that. ');
      await tool(
        'durable_promise_create',
        { id: 'preview-promise-1', timeoutMs: 3_600_000, param: { from: 'agent' } },
        'write',
        { id: 'preview-promise-1', state: 'pending' },
      );
    }
    await stream(
      'There are **2 collections**:\n\n| Collection | Documents |\n|---|---|\n| docs | 1240 |\n| tickets | 318 |\n\nTry:\n\n```sql\nSELECT count(*) FROM tickets\n```\n',
    );
    chat.messages.push({
      role: 'assistant',
      content: assistant.splice(0),
      at: Date.now(),
      stop: 'end_turn',
    });
    usage.inputTokens += 1200;
    usage.outputTokens += 140;
    emit({ kind: 'done', chatId, stop: 'end_turn', usage });
  }

  return {
    providers: async () => FAKE_PROVIDERS.map((p) => ({ ...p })),
    configureProvider: async (id, cfg) => {
      const p = FAKE_PROVIDERS.find((x) => x.id === id);
      if (!p) return { ok: false, code: 'unknown_provider', message: 'Unknown provider' };
      if (!cfg.model.trim()) return { ok: false, code: 'bad_model', message: 'Enter a model name' };
      p.model = cfg.model.trim();
      if (cfg.baseUrl) p.baseUrl = cfg.baseUrl;
      if (p.kind === 'anthropic' && typeof cfg.fallback === 'boolean') p.fallback = cfg.fallback;
      // The preview never keeps the key: it only records that one was given.
      if (cfg.apiKey) p.hasKey = true;
      p.configured = p.hasKey || !p.needsKey;
      return { ok: true, value: { ...p } };
    },
    testProvider: async (id) => {
      const p = FAKE_PROVIDERS.find((x) => x.id === id);
      if (!p) return { ok: false, code: 'unknown_provider', message: 'Unknown provider' };
      if (!p.configured) {
        return { ok: false, code: 'unconfigured', message: `${p.label} has no API key yet.` };
      }
      return { ok: true, value: { model: p.model, ms: 240 } };
    },
    list: async () => [...chats.values()].map(summary).sort((a, b) => b.updatedAt - a.updatedAt),
    get: async (chatId) => {
      const c = chats.get(chatId);
      if (!c) return notFound;
      const run = running.get(chatId);
      return {
        ok: true,
        value: {
          ...structuredClone(c),
          running: run !== undefined,
          pending: run ? [...run.pending.values()].map((p) => p.call) : [],
        },
      };
    },
    create: async (opts) => {
      const p =
        FAKE_PROVIDERS.find((x) => x.id === opts?.provider) ??
        FAKE_PROVIDERS.find((x) => x.configured) ??
        (FAKE_PROVIDERS[0] as ChatProviderInfo);
      const now = Date.now();
      const c: ChatRecord = {
        id: `c_${now.toString(36)}${Math.random().toString(36).slice(2, 8)}`,
        title: '',
        createdAt: now,
        updatedAt: now,
        provider: p.id,
        model: opts?.model ?? p.model,
        alwaysAllow: [],
        messages: [],
      };
      chats.set(c.id, c);
      return { ok: true, value: summary(c) };
    },
    send: async (chatId, text, opts) => {
      const c = chats.get(chatId);
      if (!c) return notFound;
      if (!text.trim()) return { ok: false, code: 'bad_request', message: 'Write a message first' };
      if (running.has(chatId)) {
        return { ok: false, code: 'busy', message: 'This chat is still answering. Stop it first.' };
      }
      if (opts?.provider) c.provider = opts.provider;
      if (opts?.model) c.model = opts.model;
      const p = FAKE_PROVIDERS.find((x) => x.id === c.provider);
      if (!p?.configured) {
        return {
          ok: false,
          code: 'unconfigured',
          message: `${p?.label ?? 'This provider'} has no API key yet. Add one in Settings › Agent.`,
        };
      }
      c.messages.push({ role: 'user', content: [{ type: 'text', text }], at: Date.now() });
      if (!c.title) c.title = text.replace(/\s+/g, ' ').trim().slice(0, 60);
      c.updatedAt = Date.now();
      const ctl = new AbortController();
      running.set(chatId, { ctl, pending: new Map() });
      void script(c, text, ctl.signal)
        .catch(() => {
          emit({
            kind: 'done',
            chatId,
            stop: 'cancelled',
            usage: { inputTokens: 0, outputTokens: 0 },
          });
        })
        .finally(() => {
          running.delete(chatId);
          c.updatedAt = Date.now();
        });
      return ok;
    },
    cancel: async (chatId) => {
      running.get(chatId)?.ctl.abort();
    },
    approve: async (chatId, callId, decision) => {
      const p = running.get(chatId)?.pending.get(callId);
      if (!p) return { ok: false, code: 'not_found', message: 'Nothing is waiting for approval' };
      p.resolve(decision);
      return ok;
    },
    remove: async (chatId) => {
      running.get(chatId)?.ctl.abort();
      chats.delete(chatId);
      return ok;
    },
    onEvent: (cb) => {
      listeners.add(cb);
      return () => void listeners.delete(cb);
    },
  };
}

/** The preview's updater: a manual-mode feed that finds v0.2.0 on "Check now". */
function previewUpdate(): LoamsDesktopApi['update'] {
  let state: UpdateState = { phase: 'idle' };
  let auto = true;
  let skipped: string | undefined;
  const listeners = new Set<(s: UpdateState) => void>();
  const set = (s: UpdateState) => {
    state = s;
    for (const cb of listeners) cb(s);
  };
  return {
    state: async () => state,
    // The update toast follows these pushes (CF1 Task 16).
    onState: (cb) => {
      listeners.add(cb);
      return () => void listeners.delete(cb);
    },
    autoCheck: async () => ({ enabled: auto, locked: false }),
    setAutoCheck: async (enabled) => {
      auto = enabled;
    },
    // "Check now" is a manual check: it offers a skipped version again.
    check: async () => {
      set({ phase: 'checking' });
      await new Promise((r) => globalThis.setTimeout(r, 500));
      set({ phase: 'available', version: '0.2.0', mode: 'manual' });
    },
    skip: async (version) => {
      skipped = version;
      if (state.phase === 'available' && state.version === skipped) set({ phase: 'idle' });
    },
    download: async () => undefined,
    installAndRestart: async () => undefined,
  };
}

/** The Transfers page's preview data: nothing moves, the buttons answer. */
function fakeTransfers(): NonNullable<LoamsDesktopApi['transfers']> {
  const upload: TransferJob = {
    id: 'preview-upload',
    kind: 'upload',
    tid: '01JPREVIEW0000000000000000',
    name: 'events-2026-10.parquet',
    path: '/home/me/events-2026-10.parquet',
    server: 'https://lab.example.ts.net:7790',
    ns: 'default',
    state: 'running',
    resumed: true,
    progress: {
      tid: '01JPREVIEW0000000000000000',
      direction: 'upload',
      phase: 'transferring',
      bytes_done: 6_442_450_944,
      bytes_total: 10_737_418_240,
      resumed_from: 4_311_744_512,
      rate_bps: 212_000_000,
      eta_s: 20,
      transport: 'h3',
      inflight: 8,
      retries: 0,
    },
    error: null,
    log: [],
  };
  const run: TransferJob = {
    id: 'preview-run',
    kind: 'run',
    rid: '01JPREVIEWRUN0000000000000',
    name: 'ci',
    server: 'https://lab.example.ts.net:7790',
    ns: 'default',
    state: 'running',
    resumed: false,
    progress: null,
    error: null,
    log: [
      '$ cargo test -p loams-transfer',
      '   Compiling loams-transfer v0.1.3',
      'test result: ok. 49 passed',
    ],
    logOffset: 112,
  };
  const snap: TransferSnapshot = {
    agent: { phase: 'ready', version: '0.1.3' },
    jobs: [upload, run],
  };
  const ok = { ok: true as const, value: undefined };
  return {
    snapshot: async () => snap,
    onChange: () => () => {},
    hasKey: async () => true,
    saveKey: async () => ok,
    upload: async () => ({ ok: true, value: null }),
    download: async () => ({ ok: true, value: null }),
    pause: async () => ok,
    resume: async () => ({ ok: true, value: upload }),
    cancel: async () => ok,
    dismiss: async () => undefined,
    remoteList: async () => ({
      ok: true,
      value: {
        transfers: [
          {
            tid: '01JPREVIEWDONE000000000000',
            state: 'complete',
            committed_chunks: 640,
            committed_bytes: 10_737_418_240,
          },
        ],
        runs: [{ rid: '01JPREVIEWRUN0000000000000', state: 'running', job: 'ci' }],
      },
    }),
    startRun: async () => ({ ok: true, value: run }),
    followRun: async () => ({ ok: true, value: run }),
  };
}
