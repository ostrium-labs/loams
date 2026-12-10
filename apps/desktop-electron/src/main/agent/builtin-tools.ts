// The desktop agent tools call the active server through the console protocol.
import type { ConnectorSummary } from "../../shared/contracts";
import { assertReadOnlySql } from "./sql-guard";
import type { ToolContext, ToolDef } from "./tools";

export interface BuiltinServices {
	api(path: string, init: RequestInit): Promise<Response>;
	connectors(): ConnectorSummary[];
}

const REQUEST_TIMEOUT_MS = 30_000;
const SQL_ROWS = 200;

const ns = {
	type: "string",
	minLength: 1,
	maxLength: 256,
	// Letters, digits, ".", "_" and "-", and not "." or ".." (or any dot-only name).
	pattern: "^(?!\\.+$)[A-Za-z0-9._-]+$",
	description: "The namespace (the active namespace from the context, if any).",
} as const;

function timed(signal: AbortSignal): AbortSignal {
	return AbortSignal.any([signal, AbortSignal.timeout(REQUEST_TIMEOUT_MS)]);
}

async function jsonOf(res: Response): Promise<Record<string, unknown>> {
	const text = await res.text();
	let body: Record<string, unknown> = {};
	try {
		body = text ? (JSON.parse(text) as Record<string, unknown>) : {};
	} catch {
		if (!res.ok) throw new Error(`HTTP ${res.status}: ${text.slice(0, 300)}`);
		throw new Error(`HTTP ${res.status}: the answer is not JSON`);
	}
	if (!res.ok) {
		const msg = body.message ?? body.error ?? res.statusText;
		throw new Error(`HTTP ${res.status}: ${String(msg).slice(0, 500)}`);
	}
	return body;
}

function nsPath(namespace: unknown, rest: string): string {
	return `/v1/namespaces/${encodeURIComponent(String(namespace))}${rest}`;
}

export function builtinTools(s: BuiltinServices): ToolDef[] {
	const get = async (ctx: ToolContext, path: string) =>
		jsonOf(await s.api(path, { method: "GET", signal: timed(ctx.signal) }));
	const post = async (ctx: ToolContext, path: string, body: unknown) =>
		jsonOf(
			await s.api(path, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify(body),
				signal: timed(ctx.signal),
			}),
		);
	return [
		{
			name: "collections_list",
			description:
				"List the collections in a namespace of the active Loams server, with their schemas.",
			risk: "read",
			schema: {
				type: "object",
				properties: { namespace: ns },
				required: ["namespace"],
				additionalProperties: false,
			},
			run: async (ctx, a) => {
				const body = await get(ctx, nsPath(a.namespace, "/collections"));
				return body.collections ?? body;
			},
		},
		{
			name: "search",
			description:
				'Search a collection (POST /v1/namespaces/{ns}/query). `query` is the native query body, e.g. {"from": "docs", "retrieve": [{"text": {"field": "body", "query": "refund policy", "k": 10}}], "limit": 10}. Retrievers: {"text": {field, query, k, operator?}} and {"vector": {field, query: number[], k}}; optional "filter", "fuse", "select", "offset".',
			risk: "read",
			schema: {
				type: "object",
				properties: {
					namespace: ns,
					query: { type: "object", description: "The query body." },
				},
				required: ["namespace", "query"],
				additionalProperties: false,
			},
			run: async (ctx, a) => post(ctx, nsPath(a.namespace, "/query"), a.query),
		},
		{
			name: "sql_query",
			description: `Run one read-only SQL statement (SELECT, WITH, EXPLAIN, SHOW) over the collections of a namespace. Writes are refused. At most ${SQL_ROWS} rows are returned.`,
			risk: "read",
			schema: {
				type: "object",
				properties: {
					namespace: ns,
					sql: { type: "string", minLength: 1, maxLength: 20_000 },
				},
				required: ["namespace", "sql"],
				additionalProperties: false,
			},
			run: async (ctx, a) => {
				const sql = String(a.sql);
				assertReadOnlySql(sql);
				const r = (await post(ctx, nsPath(a.namespace, "/sql"), {
					query: sql,
				})) as { columns?: unknown[]; rows?: unknown[][]; truncated?: boolean };
				const rows = Array.isArray(r.rows) ? r.rows : [];
				const cols = (Array.isArray(r.columns) ? r.columns : []).map((c) =>
					typeof c === "object" && c !== null && "name" in c
						? String((c as { name: unknown }).name)
						: String(c),
				);
				const lines = [
					`columns: ${JSON.stringify(cols)}`,
					...rows.slice(0, SQL_ROWS).map((row) => JSON.stringify(row)),
				];
				if (rows.length > SQL_ROWS || r.truncated)
					lines.push(
						`[more rows not shown: ${rows.length > SQL_ROWS ? `${rows.length - SQL_ROWS} cut here` : "the server truncated the result"}]`,
					);
				lines.push(`(${Math.min(rows.length, SQL_ROWS)} rows)`);
				return lines.join("\n");
			},
		},
		{
			name: "streams_list",
			description: "List the streams in a namespace (partitions, retention).",
			risk: "read",
			schema: {
				type: "object",
				properties: { namespace: ns },
				required: ["namespace"],
				additionalProperties: false,
			},
			run: async (ctx, a) => {
				const b = await get(ctx, nsPath(a.namespace, "/streams"));
				return b.streams ?? b;
			},
		},
		{
			name: "links_list",
			description:
				"List the links in a namespace (source stream, target, status, lag).",
			risk: "read",
			schema: {
				type: "object",
				properties: { namespace: ns },
				required: ["namespace"],
				additionalProperties: false,
			},
			run: async (ctx, a) => {
				const b = await get(ctx, nsPath(a.namespace, "/links"));
				return b.links ?? b;
			},
		},
		{
			name: "connectors_search",
			description:
				"Search the bundled connector catalog by text, category and direction (source or sink).",
			risk: "read",
			schema: {
				type: "object",
				properties: {
					query: { type: "string", maxLength: 200 },
					category: { type: "string", maxLength: 100 },
					direction: { type: "string", enum: ["source", "sink"] },
					limit: { type: "integer", minimum: 1, maximum: 100 },
				},
				additionalProperties: false,
			},
			run: async (_ctx, a) => {
				const q =
					typeof a.query === "string" ? a.query.toLowerCase().trim() : "";
				const cat =
					typeof a.category === "string" ? a.category.toLowerCase() : "";
				const hits = s.connectors().filter((c) => {
					if (cat && c.category.toLowerCase() !== cat) return false;
					if (a.direction === "source" && !c.source) return false;
					if (a.direction === "sink" && !c.sink) return false;
					if (!q) return true;
					return `${c.id} ${c.name} ${c.category}`.toLowerCase().includes(q);
				});
				const limit = typeof a.limit === "number" ? a.limit : 25;
				return {
					total: hits.length,
					connectors: hits.slice(0, limit).map((c) => ({
						id: c.id,
						name: c.name,
						category: c.category,
						status: c.status,
						source: c.source,
						sink: c.sink,
						auth: c.auth,
						...(c.stub ? { stub: true } : {}),
					})),
				};
			},
		},
	];
}
