// `loams-listing index build <dir> --out <dir>`: the index repository's
// listings become deterministic indexes and one revocation list (design 73
// section 5, D1460; OP2-B decisions 1, 5 and 6). The publish workflow signs
// the files; this tool never signs and never fetches anything.
//
//   index.json     index v1: v1 listings only, for 0.1.x agentd (a v2 listing would
//                  make it refuse the whole index)
//   index.v2.json  index v2: every listing, with a `tier` on each version
//   revocations.json  the root list plus one `disable` entry per listing of each
//                  suspended namespace
//
// Input layout (the loams-marketplace repository):
//   listings/<namespace>/<name>/versions/<version>/listing.json
//   listings/<namespace>/<name>/versions/<version>/yanked.json    {"reason": "..."}, optional
//   listings/<namespace>/<name>/versions/<version>/verified.json  verified.v1.json, optional
//   publishers/<namespace>.json                                   publisher.v1.json, optional
//   revocations.json                                              optional
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { formatIssue, hasErrors, isReservedNamespace, lint, type LintOptions } from './lint.js';
import { LISTING_V2_SCHEMA_ID, validateAgainst } from './schema.js';
import { compare, isPrerelease, isRange } from './semver.js';
import type { Listing } from './types.js';

export const INDEX_SCHEMA_ID = 'https://loams.dev/schemas/index/v1.json';
export const INDEX_V2_SCHEMA_ID = 'https://loams.dev/schemas/index/v2.json';
export const REVOCATIONS_SCHEMA_ID = 'https://loams.dev/schemas/revocations/v1.json';

export class IndexError extends Error {
  constructor(public readonly problems: string[]) {
    super(problems.join('\n'));
  }
}

/** JSON with object keys sorted at every level: the same data always gives the same bytes. */
export function canonical(value: unknown): string {
  return `${JSON.stringify(sortKeys(value), null, 2)}\n`;
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value).sort()) out[key] = sortKeys((value as Record<string, unknown>)[key]);
    return out;
  }
  return value;
}

function sha256(text: string): string {
  return createHash('sha256').update(text).digest('hex');
}

function dirs(path: string): string[] {
  if (!existsSync(path)) return [];
  return readdirSync(path)
    .filter((name) => !name.startsWith('.') && statSync(join(path, name)).isDirectory())
    .sort();
}

export type Tier = 'first-party' | 'verified' | 'community';
export type AnyListing = Listing | (Omit<Listing, '$schema' | 'kind'> & { $schema: typeof LISTING_V2_SCHEMA_ID; kind: string });

export interface IndexVersion {
  version: string;
  yanked?: string;
  listing_sha256: string;
  listing: Listing;
}

export interface IndexEntry {
  id: string;
  kind: Listing['kind'];
  title: string;
  summary: string;
  tier: Tier;
  latest?: string;
  versions: IndexVersion[];
}

export interface Index {
  $schema: string;
  index_version: 1;
  source_commit?: string;
  listings: IndexEntry[];
}

export interface IndexVersionV2 {
  version: string;
  tier: Tier;
  yanked?: string;
  listing_sha256: string;
  listing: AnyListing;
}

export interface IndexEntryV2 {
  id: string;
  kind: string;
  title: string;
  summary: string;
  tier: Tier;
  latest?: string;
  versions: IndexVersionV2[];
}

export interface IndexV2 {
  $schema: string;
  index_version: 2;
  source_commit?: string;
  listings: IndexEntryV2[];
}

export interface BuildOptions extends LintOptions {
  /** The index repository's commit, recorded in both indexes. */
  sourceCommit?: string;
}

export interface Revocation {
  id: string;
  versions: string;
  severity: 'warn' | 'disable';
  reason: string;
  date: string;
  advisory?: string;
}

export interface BuildResult {
  /** index.json: index v1, v1 listings only. */
  index: Index;
  /** index.v2.json: every listing, a tier on each version. */
  indexV2: IndexV2;
  revocations: { $schema: string; revocations: Revocation[] };
  warnings: string[];
}

function latestOf(versions: { version: string; yanked?: string }[]): string | undefined {
  const live = versions.filter((v) => v.yanked === undefined).map((v) => v.version);
  const stable = live.filter((v) => !isPrerelease(v));
  return (stable.length > 0 ? stable : live).at(-1);
}

function isV2(listing: AnyListing): boolean {
  return listing.$schema === LISTING_V2_SCHEMA_ID;
}

/** Reads a JSON file; a read or parse failure is a problem, not an exception. */
function readJson(file: string, where: string, problems: string[]): unknown {
  try {
    return JSON.parse(readFileSync(file, 'utf8')) as unknown;
  } catch (error) {
    problems.push(`${where}: not JSON (${(error as Error).message})`);
    return undefined;
  }
}

function schemaProblems(name: Parameters<typeof validateAgainst>[0], doc: unknown, where: string): string[] {
  return validateAgainst(name, doc).map((i) => `${where}${i.path ? `#${i.path}` : ''}: ${i.message}`);
}

/**
 * A version's tier from evidence (OP2-B decision 5): first-party for the reserved namespaces;
 * verified with a valid verified.json plus `security_contact` plus `provenance`; else community.
 */
function tierOf(namespace: string, listing: AnyListing, verified: boolean): Tier {
  if (isReservedNamespace(namespace)) return 'first-party';
  return verified && listing.security_contact && listing.provenance ? 'verified' : 'community';
}

const byCanonical = (a: unknown, b: unknown): number => {
  const [x, y] = [canonical(a), canonical(b)];
  return x < y ? -1 : x > y ? 1 : 0;
};

export function buildIndex(root: string, options: BuildOptions = {}): BuildResult {
  const problems: string[] = [];
  const warnings: string[] = [];
  const entries: IndexEntryV2[] = [];
  const listingsDir = join(root, 'listings');
  if (!existsSync(listingsDir)) throw new IndexError([`${listingsDir} does not exist`]);

  for (const namespace of dirs(listingsDir)) {
    for (const name of dirs(join(listingsDir, namespace))) {
      const id = `${namespace}/${name}`;
      const versions: IndexVersionV2[] = [];
      for (const version of dirs(join(listingsDir, namespace, name, 'versions'))) {
        const dir = join(listingsDir, namespace, name, 'versions', version);
        const file = join(dir, 'listing.json');
        const where = `listings/${id}/versions/${version}/listing.json`;
        if (!existsSync(file)) {
          problems.push(`${where}: missing`);
          continue;
        }
        let listing: AnyListing;
        try {
          listing = JSON.parse(readFileSync(file, 'utf8')) as AnyListing;
        } catch (error) {
          problems.push(`${where}: not JSON (${(error as Error).message})`);
          continue;
        }
        const issues = lint(listing, options);
        for (const issue of issues) (issue.severity === 'error' ? problems : warnings).push(formatIssue(where, issue));
        if (hasErrors(issues)) continue;
        if (listing.id !== id) problems.push(`${where}: id ${listing.id} is not ${id}, its directory`);
        if (listing.version !== version) problems.push(`${where}: version ${listing.version} is not ${version}, its directory`);
        let yanked: string | undefined;
        const yankedFile = join(dir, 'yanked.json');
        if (existsSync(yankedFile)) {
          const reason = (JSON.parse(readFileSync(yankedFile, 'utf8')) as { reason?: unknown }).reason;
          if (typeof reason !== 'string' || reason.length === 0) problems.push(`${where}: yanked.json needs a reason`);
          else yanked = reason;
        }
        let verified = false;
        const verifiedFile = join(dir, 'verified.json');
        if (existsSync(verifiedFile)) {
          const verifiedWhere = `listings/${id}/versions/${version}/verified.json`;
          const doc = readJson(verifiedFile, verifiedWhere, problems);
          if (doc !== undefined) {
            const bad = schemaProblems('verified.v1.json', doc, verifiedWhere);
            problems.push(...bad);
            verified = bad.length === 0;
          }
        }
        const text = canonical(listing);
        versions.push({
          version,
          tier: tierOf(namespace, listing, verified),
          ...(yanked !== undefined ? { yanked } : {}),
          listing_sha256: sha256(text),
          listing: JSON.parse(text) as AnyListing,
        });
      }
      if (versions.length === 0) {
        problems.push(`listings/${id}: no versions`);
        continue;
      }
      versions.sort((a, b) => compare(a.version, b.version));
      entries.push(entryOf(id, versions));
      const newest = versions.at(-1)!.listing;
      if (versions.some((v) => v.listing.kind !== newest.kind)) problems.push(`listings/${id}: a listing keeps its kind across versions`);
    }
  }

  // Suspension: one disable entry per listing of a suspended namespace, so 0.1.x clients honour it too.
  const suspended: Revocation[] = [];
  const publishersDir = join(root, 'publishers');
  if (existsSync(publishersDir)) {
    for (const file of readdirSync(publishersDir).filter((f) => f.endsWith('.json')).sort()) {
      const where = `publishers/${file}`;
      const doc = readJson(join(publishersDir, file), where, problems) as { namespace?: string; suspended?: { reason: string; date: string } } | undefined;
      if (doc === undefined) continue;
      const bad = schemaProblems('publisher.v1.json', doc, where);
      problems.push(...bad);
      if (bad.length > 0) continue;
      const namespace = file.slice(0, -'.json'.length);
      if (doc.namespace !== namespace) problems.push(`${where}: namespace ${doc.namespace} is not ${namespace}, its file name`);
      if (!doc.suspended) continue;
      for (const entry of entries.filter((e) => e.id.startsWith(`${namespace}/`))) {
        suspended.push({ id: entry.id, versions: '*', severity: 'disable', reason: doc.suspended.reason, date: doc.suspended.date });
      }
    }
  }

  let revocations: Revocation[] = [];
  const revocationsFile = join(root, 'revocations.json');
  if (existsSync(revocationsFile)) {
    const doc = JSON.parse(readFileSync(revocationsFile, 'utf8')) as { revocations?: Revocation[] };
    problems.push(...schemaProblems('revocations.v1.json', doc, 'revocations.json'));
    revocations = doc.revocations ?? [];
    revocations.forEach((entry, i) => {
      const range = (entry as { versions?: unknown }).versions;
      if (typeof range === 'string' && !isRange(range)) problems.push(`revocations.json#/revocations/${i}/versions: ${range} is not a version range`);
    });
  }
  const seen = new Set<string>();
  revocations = [...revocations, ...suspended]
    .filter((entry) => {
      const key = canonical(entry);
      return !seen.has(key) && seen.add(key);
    })
    .sort(byCanonical);

  if (problems.length > 0) throw new IndexError(problems);
  entries.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));

  const indexV2: IndexV2 = {
    $schema: INDEX_V2_SCHEMA_ID,
    index_version: 2,
    ...(options.sourceCommit ? { source_commit: options.sourceCommit } : {}),
    listings: entries,
  };
  // index.json: only the v1 listings, and no per-version tier.
  const v1Entries: IndexEntry[] = [];
  for (const entry of entries) {
    const kept = entry.versions.filter((v) => !isV2(v.listing));
    if (kept.length === 0) continue;
    const { id, kind, title, summary, tier, latest } = entryOf(entry.id, kept);
    v1Entries.push({
      id,
      kind: kind as Listing['kind'],
      title,
      summary,
      tier,
      ...(latest !== undefined ? { latest } : {}),
      versions: kept.map(({ tier: _tier, ...rest }) => rest as IndexVersion),
    });
  }
  const index: Index = {
    $schema: INDEX_SCHEMA_ID,
    index_version: 1,
    ...(options.sourceCommit ? { source_commit: options.sourceCommit } : {}),
    listings: v1Entries,
  };
  const issues = [
    ...schemaProblems('index.v1.json', index, 'index.json'),
    ...schemaProblems('index.v2.json', indexV2, 'index.v2.json'),
  ];
  if (issues.length > 0) throw new IndexError(issues);
  return { index, indexV2, revocations: { $schema: REVOCATIONS_SCHEMA_ID, revocations }, warnings };
}

/** One entry from ascending versions: title and kind of the newest, the tier of `latest` (else the newest). */
function entryOf(id: string, versions: IndexVersionV2[]): IndexEntryV2 {
  const newest = versions.at(-1)!;
  const latest = latestOf(versions);
  const tier = (versions.find((v) => v.version === latest) ?? newest).tier;
  return {
    id,
    kind: newest.listing.kind,
    title: newest.listing.title,
    summary: newest.listing.summary,
    tier,
    ...(latest !== undefined ? { latest } : {}),
    versions,
  };
}

/** Writes index.json, index.v2.json and revocations.json into `out`; returns their paths. */
export function writeIndex(result: BuildResult, out: string): string[] {
  mkdirSync(out, { recursive: true });
  const files: [string, unknown][] = [
    ['index.json', result.index],
    ['index.v2.json', result.indexV2],
    ['revocations.json', result.revocations],
  ];
  return files.map(([name, value]) => {
    const path = join(out, name);
    writeFileSync(path, canonical(value));
    return path;
  });
}
