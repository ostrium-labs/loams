import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it } from 'vite-plus/test';
import { buildIndex, canonical, IndexError, writeIndex } from '../src/index-build.js';
import { validateAgainst } from '../src/schema.js';
import type { Listing } from '../src/types.js';
import { TESTDATA } from './helpers.js';
import { fixture, validFixtures } from './helpers.js';

let dirs: string[] = [];
afterEach(() => {
  for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
  dirs = [];
});

function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'loams-index-'));
  dirs.push(dir);
  return dir;
}

function put(root: string, listing: { id: string; version: string }, text = `${JSON.stringify(listing, null, 2)}\n`, yanked?: string, extra: Record<string, unknown> = {}): void {
  const dir = join(root, 'listings', listing.id, 'versions', listing.version);
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, 'listing.json'), text);
  if (yanked) writeFileSync(join(dir, 'yanked.json'), JSON.stringify({ reason: yanked }));
  for (const [name, doc] of Object.entries(extra)) writeFileSync(join(dir, name), JSON.stringify(doc));
}

type V2 = { $schema: string; id: string; version: string; security_contact?: string; provenance?: unknown };

function v2fixture(name: string, id?: string): V2 {
  const doc = JSON.parse(readFileSync(new URL(`v2/valid/${name}`, TESTDATA), 'utf8')) as V2;
  if (id) doc.id = id;
  return doc;
}

const VERIFIED = {
  suite: 'lic-0.1',
  report_sha256: 'a'.repeat(64),
  run_url: 'https://github.com/ostrium-labs/loams-marketplace/actions/runs/1',
  reviewed_by: { login: 'maintainer', id: 7 },
  date: '2026-11-02',
};

function publisher(namespace: string, extra: Record<string, unknown> = {}): string {
  return JSON.stringify({ namespace, github: { login: namespace, id: 42, type: 'Organization' }, maintainers: [{ login: 'maintainer', id: 7 }], ...extra });
}

function putPublisher(root: string, namespace: string, extra?: Record<string, unknown>): void {
  mkdirSync(join(root, 'publishers'), { recursive: true });
  writeFileSync(join(root, 'publishers', `${namespace}.json`), publisher(namespace, extra));
}

/** The MK0 index fixture tree: the v1 valid fixtures (but the Bun starter) and loams-starter 0.1.1. */
function seedMk0(root: string): void {
  const listings = validFixtures().filter((f) => !f.includes('bun')).map(fixture);
  for (const listing of [...listings, withVersion(listings.find((l) => l.id === 'ostrium/loams-starter')!, '0.1.1')]) put(root, listing);
}

/** Reverses an object's key order at every level: same data, different bytes. */
function reversed(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(reversed);
  if (value && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value).reverse()) out[key] = reversed((value as Record<string, unknown>)[key]);
    return out;
  }
  return value;
}

function withVersion(listing: Listing, version: string): Listing {
  const out = structuredClone(listing);
  out.version = version;
  if (out.artifact?.type === 'npm') out.artifact.version = version;
  if (out.mcp_server) out.mcp_server.server = { ...out.mcp_server.server, version };
  return out;
}

const REVOCATIONS = {
  revocations: [
    { id: 'ostrium/loams-starter', versions: '>=0.1.0, <0.1.1', severity: 'disable', reason: 'Leaked a token.', date: '2026-10-22' },
    { id: 'ostrium/github-mcp-server', versions: '=2.0.3', severity: 'warn', reason: 'Upstream advisory.', date: '2026-10-21' },
  ],
};

function seed(root: string, order: 'forward' | 'backward'): void {
  const listings = validFixtures().map(fixture);
  const all = [...listings, withVersion(listings[0]!, '0.1.1'), withVersion(listings[0]!, '0.2.0-rc.1')];
  for (const listing of order === 'forward' ? all : [...all].reverse()) {
    const text = order === 'forward' ? `${JSON.stringify(listing, null, 2)}\n` : JSON.stringify(reversed(listing));
    put(root, listing, text);
  }
  const revocations = order === 'forward' ? REVOCATIONS : { revocations: [...REVOCATIONS.revocations].reverse().map(reversed) };
  writeFileSync(join(root, 'revocations.json'), JSON.stringify(revocations));
}

describe('index build', () => {
  it('index_build_is_deterministic', () => {
    const a = tempDir();
    const b = tempDir();
    seed(a, 'forward');
    seed(b, 'backward');
    const outA = writeIndex(buildIndex(a), join(a, 'out'));
    const outB = writeIndex(buildIndex(b), join(b, 'out'));
    const again = writeIndex(buildIndex(a), join(a, 'again'));
    for (let i = 0; i < outA.length; i++) {
      const bytes = readFileSync(outA[i]!, 'utf8');
      expect(readFileSync(outB[i]!, 'utf8')).toBe(bytes);
      expect(readFileSync(again[i]!, 'utf8')).toBe(bytes);
    }
  });

  it('writes an index that matches index.v1.json, sorted by id and version', () => {
    const root = tempDir();
    seed(root, 'forward');
    const { index, revocations } = buildIndex(root, { sourceCommit: 'a'.repeat(40) });
    expect(validateAgainst('index.v1.json', index)).toEqual([]);
    expect(validateAgainst('revocations.v1.json', revocations)).toEqual([]);
    const ids = index.listings.map((l) => l.id);
    expect(ids).toEqual([...ids].sort());
    const starter = index.listings.find((l) => l.id === 'ostrium/loams-starter')!;
    expect(starter.versions.map((v) => v.version)).toEqual(['0.1.0', '0.1.1', '0.2.0-rc.1']);
    expect(starter.latest).toBe('0.1.1');
    expect(starter.tier).toBe('first-party');
    expect(index.listings.find((l) => l.id === 'example-org/research-assistant')!.tier).toBe('community');
    expect(index.source_commit).toBe('a'.repeat(40));
  });

  it('pins each version by the sha256 of its canonical listing', async () => {
    const root = tempDir();
    seed(root, 'forward');
    const { index } = buildIndex(root);
    const { createHash } = await import('node:crypto');
    for (const entry of index.listings) {
      for (const version of entry.versions) {
        expect(version.listing_sha256).toBe(createHash('sha256').update(canonical(version.listing)).digest('hex'));
      }
    }
  });

  it('skips yanked versions for latest', () => {
    const root = tempDir();
    const base = fixture('valid/agent-mastra-acp.json');
    put(root, base);
    const next = withVersion(base, '0.1.1');
    put(root, next, undefined, 'Broke the notes database.');
    const [entry] = buildIndex(root).index.listings;
    expect(entry!.latest).toBe('0.1.0');
    expect(entry!.versions[1]!.yanked).toBe('Broke the notes database.');
  });

  it('refuses a listing whose id or version is not its directory', () => {
    const root = tempDir();
    const listing = fixture('valid/agent-mastra-acp.json');
    const dir = join(root, 'listings', 'ostrium', 'other', 'versions', '0.1.0');
    mkdirSync(dir, { recursive: true });
    writeFileSync(join(dir, 'listing.json'), JSON.stringify(listing));
    expect(() => buildIndex(root)).toThrow(IndexError);
    try {
      buildIndex(root);
    } catch (error) {
      expect((error as IndexError).problems.join('\n')).toMatch(/is not ostrium\/other/);
    }
  });

  it('refuses invalid listings and, with --first-party-only, other namespaces', () => {
    const root = tempDir();
    put(root, fixture('valid/agent-pydantic-ai-a2a.json'));
    expect(() => buildIndex(root)).not.toThrow();
    expect(() => buildIndex(root, { firstPartyOnly: true })).toThrow(/namespace-first-party/);
    const bad = fixture('valid/agent-mastra-acp.json');
    (bad as unknown as Record<string, unknown>).pricing = 'paid';
    put(root, bad);
    expect(() => buildIndex(root)).toThrow(/\[schema\]/);
  });

  it('refuses a malformed revocation list', () => {
    const root = tempDir();
    put(root, fixture('valid/agent-mastra-acp.json'));
    writeFileSync(join(root, 'revocations.json'), JSON.stringify({ revocations: [{ id: 'ostrium/x', versions: 'soon', severity: 'disable', reason: 'r', date: '2026-10-22' }] }));
    expect(() => buildIndex(root)).toThrow(/not a version range/);
    writeFileSync(join(root, 'revocations.json'), JSON.stringify({ revocations: [{ id: 'ostrium/x', versions: '*', severity: 'delete', reason: 'r', date: '2026-10-22' }] }));
    expect(() => buildIndex(root)).toThrow(IndexError);
  });

  it('writes an empty revocation list when there is none', () => {
    const root = tempDir();
    put(root, fixture('valid/harness-native.json'));
    expect(buildIndex(root).revocations.revocations).toEqual([]);
  });

  it('index_v1_output_excludes_v2_listings', () => {
    const root = tempDir();
    seed(root, 'forward');
    put(root, v2fixture('app-oci.json'));
    put(root, v2fixture('agent-v2.json'), undefined, undefined);
    const { index, indexV2 } = buildIndex(root);
    const v1 = JSON.stringify(index);
    expect(v1).not.toContain('listing/v2.json');
    expect(index.listings.map((l) => l.id)).not.toContain('acme/notes-app');
    expect(validateAgainst('index.v1.json', index)).toEqual([]);
    expect(index.listings.every((l) => l.versions.every((v) => !('tier' in v)))).toBe(true);
    // The v2 agent shares an id with a v1 listing: index v1 keeps the v1 versions only.
    const starter = index.listings.find((l) => l.id === 'ostrium/loams-starter')!;
    expect(starter.versions.map((v) => v.version)).toEqual(['0.1.0', '0.1.1', '0.2.0-rc.1']);
    // Index v2 has all of them.
    expect(indexV2.listings.map((l) => l.id)).toContain('acme/notes-app');
    expect(validateAgainst('index.v2.json', indexV2)).toEqual([]);
  });

  it('index_v1_output_is_byte_identical_to_mk0', () => {
    const root = tempDir();
    seedMk0(root);
    const mk0 = readFileSync(fileURLToPath(new URL('../../../crates/loams-agentd-marketplace/testdata/index/index.json', import.meta.url)), 'utf8');
    expect(canonical(buildIndex(root, { sourceCommit: '1'.repeat(40) }).index)).toBe(mk0);
    // With v2 listings added, index.json does not change.
    put(root, v2fixture('app-oci.json'));
    put(root, v2fixture('engine-kustomize.json'));
    expect(canonical(buildIndex(root, { sourceCommit: '1'.repeat(40) }).index)).toBe(mk0);
  });

  it('index_v2_has_tier_per_version', () => {
    const root = tempDir();
    const base = v2fixture('app-helm.json');
    put(root, base, undefined, undefined, { 'verified.json': VERIFIED });
    const next = { ...base, version: '3.2.0', package: { ...(base as unknown as { package: object }).package, version: '3.2.0' } };
    put(root, next);
    const { indexV2 } = buildIndex(root);
    expect(validateAgainst('index.v2.json', indexV2)).toEqual([]);
    const [entry] = indexV2.listings;
    expect(entry!.versions.map((v) => [v.version, v.tier])).toEqual([
      ['3.1.0', 'verified'],
      ['3.2.0', 'community'],
    ]);
    // The entry's tier is latest's.
    expect(entry!.latest).toBe('3.2.0');
    expect(entry!.tier).toBe('community');
  });

  it('verified_needs_all_evidence', () => {
    const tierOf = (listing: V2, evidence: boolean) => {
      const root = tempDir();
      put(root, listing, undefined, undefined, evidence ? { 'verified.json': VERIFIED } : {});
      return buildIndex(root).indexV2.listings[0]!.versions[0]!.tier;
    };
    const full = v2fixture('app-oci.json');
    expect(tierOf(full, true)).toBe('verified');
    expect(tierOf(full, false)).toBe('community');
    const noContact = { ...full };
    delete noContact.security_contact;
    expect(tierOf(noContact, true)).toBe('community');
    const noProvenance = { ...full };
    delete noProvenance.provenance;
    expect(tierOf(noProvenance, true)).toBe('community');
    // A malformed verified.json is an error, not a silent community.
    const root = tempDir();
    put(root, full, undefined, undefined, { 'verified.json': { ...VERIFIED, suite: 'other' } });
    expect(() => buildIndex(root)).toThrow(/verified\.json/);
  });

  it('reserved_namespace_is_first_party', () => {
    const root = tempDir();
    put(root, v2fixture('app-oci.json', 'loams-labs/notes'));
    put(root, v2fixture('app-oci.json', 'ostrium/notes'));
    put(root, v2fixture('app-oci.json', 'loamsx/notes'));
    const { indexV2, index } = buildIndex(root);
    const tiers = Object.fromEntries(indexV2.listings.map((l) => [l.id, [l.tier, l.versions[0]!.tier]]));
    expect(tiers).toEqual({
      'loams-labs/notes': ['first-party', 'first-party'],
      'loamsx/notes': ['community', 'community'],
      'ostrium/notes': ['first-party', 'first-party'],
    });
    expect(index.listings).toEqual([]);
  });

  it('suspended_namespace_expands_to_revocations', () => {
    const root = tempDir();
    seed(root, 'forward');
    put(root, v2fixture('app-oci.json'));
    put(root, v2fixture('app-helm.json'));
    put(root, v2fixture('app-oci.json', 'acme/other'));
    putPublisher(root, 'acme', { suspended: { reason: 'Account compromised.', date: '2026-11-03' } });
    putPublisher(root, 'ostrium');
    const { revocations } = buildIndex(root);
    const entry = (id: string) => ({ id, versions: '*', severity: 'disable', reason: 'Account compromised.', date: '2026-11-03' });
    const acme = revocations.revocations.filter((r) => r.id.startsWith('acme/'));
    expect(acme).toEqual([entry('acme/notes-app'), entry('acme/other'), entry('acme/wiki')].sort((a, b) => canonical(a).localeCompare(canonical(b))));
    // Merged with the root list, sorted and canonical: the root's two entries are still there.
    expect(revocations.revocations).toHaveLength(5);
    expect(revocations.revocations.map((r) => canonical(r))).toEqual(revocations.revocations.map((r) => canonical(r)).sort());
    expect(validateAgainst('revocations.v1.json', revocations)).toEqual([]);
    // Suspending changes nothing else, and the files are deterministic.
    const out = writeIndex(buildIndex(root), join(root, 'out'));
    expect(readFileSync(out[2]!, 'utf8')).toBe(canonical(revocations));
  });

  it('refuses a malformed publisher file or one whose namespace is not its name', () => {
    const root = tempDir();
    put(root, v2fixture('app-oci.json'));
    mkdirSync(join(root, 'publishers'), { recursive: true });
    writeFileSync(join(root, 'publishers', 'acme.json'), publisher('other'));
    expect(() => buildIndex(root)).toThrow(/is not acme, its file name/);
    writeFileSync(join(root, 'publishers', 'acme.json'), JSON.stringify({ namespace: 'acme' }));
    expect(() => buildIndex(root)).toThrow(/publishers\/acme\.json/);
  });

  it('index_build_is_deterministic_for_v2', () => {
    const [a, b] = [tempDir(), tempDir()];
    for (const [root, order] of [[a, 'forward'], [b, 'backward']] as const) {
      seed(root, order);
      const docs: [V2, Record<string, unknown>][] = [[v2fixture('app-oci.json'), { 'verified.json': VERIFIED }], [v2fixture('app-helm.json'), {}]];
      for (const [doc, extra] of order === 'forward' ? docs : [...docs].reverse()) {
        put(root, doc, order === 'forward' ? undefined : JSON.stringify(reversed(doc)), undefined, extra);
      }
      putPublisher(root, 'acme', { suspended: { reason: 'r', date: '2026-11-03' } });
    }
    const outA = writeIndex(buildIndex(a, { sourceCommit: 'b'.repeat(40) }), join(a, 'out'));
    const outB = writeIndex(buildIndex(b, { sourceCommit: 'b'.repeat(40) }), join(b, 'out'));
    expect(outA.map((f) => f.split('/').at(-1))).toEqual(['index.json', 'index.v2.json', 'revocations.json']);
    for (let i = 0; i < outA.length; i++) expect(readFileSync(outB[i]!, 'utf8')).toBe(readFileSync(outA[i]!, 'utf8'));
  });
});
