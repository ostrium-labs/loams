# 88 — Loams Enterprise Search: connectors, permissions, ontology and chat

Status: **Approved** · 2026-12-09 (owner: "go ahead"; then "documented warning is fine, go with your default sizes, add bifrost or litellm as ai gateway"). The owner set the direction on 2026-12-09 in conversation:
- "Enterprise AI Search engine … built integration on top, one click to sync codebase, github, slack, jira data etc, so it will be like glean, pipes hub, keep engine and desktop"
- "search and chat only"
- "build a connector framework like camel in rust, easy to add more connectors with yaml"
- "keep current studio app, we will modify it like kibana + t3 code"
- "a auto ontology based ingest and graph db … permission and graph rag"
- Connectors write to the Loams log, no Fluss or Iggy (owner chose option A).
- "use current desktop app as starting point, the main will be a chat interface where they get answers backed by search sources and other pages where they also see collections and documents; the chat app already uses claude code or codex or opencode etc"
- "shared server for the company, desktop is the client"

Decisions **D2720–D2739** and questions **Q1710–Q1719** use a reserved block. Plan stub: ES1, written after approval. **This document writes no code.**

Builds on [§87](87-loams-search-engine.md), the engine (unified query, `_acl` permissions, graph-linked collections).

Markers: **(verify)** means not yet checked against a primary source; **(estimate)** means judged, not measured.

---

## 1. Summary

A company runs the Loams engine on a shared server. An admin connects GitHub, Git repositories, Slack and Jira in one click each. Loams syncs them continuously, keeps each item's permissions, extracts people, repos, tickets, services and the links between them into a graph, and lets every employee ask questions in **Loams Desktop**. Answers come from the employee's chosen coding-agent CLI (Claude Code, Codex, opencode, …), which searches Loams through a search tool and cites the sources. Browse pages show collections, documents, connectors and the graph.

```
 Desktop (per user)                         Company server (engine + Bifrost + Zitadel + OpenFGA)
 ┌───────────────────────┐                  ┌──────────────────────────────────────────────────┐
 │ Chat (Studio threads) │  OIDC token      │ Connector runtime ──► Loams log ──► loams-link   │
 │  agent CLI ─► MCP tool├─────────────────►│   YAML + Rust          │            ├► collection │
 │ Browse pages          │  unified query   │                        │            ├► graph      │
 └───────────────────────┘                  │ Ontology extractor ◄───┘            └► _acl/FGA   │
                                            │ Unified search (§87) with permission filter      │
                                            └──────────────────────────────────────────────────┘
```

## 2. Goals, non-goals, anti-goals

**Goals**
1. One-click connect for GitHub, Git (any remote), Slack, Jira; then Confluence, Google Drive, Notion, Linear, Zendesk.
2. Adding a typical REST connector is a YAML file, no Rust, reviewable in one pull request (D2720).
3. Every indexed item keeps its source permissions; nobody finds anything through Loams they could not open at the source.
4. Answers in chat cite their sources inline; each citation opens the passage.
5. Sync is incremental and resumable; a connector's health is visible.

**Non-goals**
- Writing back to sources (creating tickets, posting messages). Read-only.
- A hosted SaaS. Self-hosted only.
- Coding-agent features in the chat (diffs, terminals, worktrees) — hidden in search mode, not deleted.
- Our own LLM runtime for answers in v1 (the user's agent CLI answers).

**Anti-goals**
- A permission leak through any path: search, graph expansion, entity names, snippets, counts, or the agent's tool output.
- Connector credentials on employee laptops. They live on the server only.
- A connector framework that needs a JVM or another stateful service.

## 3. What exists today

| Piece | Where | State |
|---|---|---|
| Desktop app with Studio threads running Claude Code, Codex, opencode, Pi, ACP agents | `apps/desktop-electron`, `web/packages/studio-ui`, `loams-agentd` | Ships (experimental) |
| MCP tool server in the agent daemon | `crates/loams-agentd-mcp` | Ships; talks only to local agentd over loopback. Calling a remote engine with the user's OIDC token is a **new path** |
| Connector framework: `Source` trait, pipeline with fenced checkpoints, retries, dead-letter queue, rate limiter, CloudEvents | `fabric/crates/loams-connector-sdk` | Ships |
| Declarative HTTP-API connectors (`loams.flow/v1` profiles): auth, pagination, templates, webhook signatures | `fabric/crates/loams-connector-http`; 35 profiles in `connectors/profiles/` incl. github, jira, slack, zendesk, google-workspace; fixtures in `conformance/connectors/fixtures/` | Ships; writes through `FabricWriter` (ingest + Iggy) |
| Connector catalogue, 205 entries, generated from `connectors/registry/catalog.csv` | `connectors/registry` | Catalogue only |
| Exactly-once stream → target | `loams-link` | Ships |
| Git over object storage, `git-remote-loams` | `loams-git` | Experimental |
| Identity: Zitadel → OpenFGA, signed webhook, reconciliation | `loams-identity-sync`, `loams-authz` | Ships behind `authz` |
| Console host, plugin slots, UI kit | `web/packages/{console-host,slots,ui,admin-ui}` | Ships |

## 4. Design

### 4.1 Connector framework (D2720–D2724)

A **connector** is a YAML profile in `connectors/profiles/<name>.yaml`, run by the **existing** connector framework in `fabric/` (`loams-connector-sdk` + `loams-connector-http`), Camel-style: a source, a chain of steps, and a sink that is always the Loams log. This design **extends** that framework; it does not start a new one (D2720). The `loams.flow/v1` profile format gains, additively, the keys this product needs: `map`, `acl`, `links`, `deletes`, OAuth2 one-click auth, and webhook-to-stream routing. Existing profiles keep working.

What is new in the framework:
- **A log sink** (`LogWriter`) beside `FabricWriter`: records go to the Loams log as CloudEvents; search connectors use it, and Iggy is not in the path (D2721).
- **Search keys** in the profile (below) and a `search` profile kind that requires `map` and `acl`.
- **OAuth2 authorization-code flow** with server-side token storage and refresh, for one-click connect.
- **Delete reconciliation** and **ACL resolvers**.

The sketch below shows the target shape for the Jira profile (key names indicative; the builder fits them to the existing `loams.flow/v1` schema):

```yaml
apiVersion: loams.flow/v1
kind: Profile
id: jira
display: Jira Cloud
auth:
  type: oauth2                      # one-click: authorization code flow, server-side token storage
  authorize_url: https://auth.atlassian.com/authorize
  token_url: https://auth.atlassian.com/oauth/token
  scopes: [read:jira-work, read:jira-user, offline_access]
config:
  - { name: site, type: string, required: true }
streams:
  issues:
    request:
      method: GET
      url: "https://api.atlassian.com/ex/jira/{{config.cloud_id}}/rest/api/3/search/jql"
      params: { jql: "updated >= '{{cursor | default('1970-01-01')}}' order by updated asc", fields: "*all" }
    paginate: { type: token, next: "$.nextPageToken", param: nextPageToken }
    records: "$.issues[*]"
    cursor: { field: "$.fields.updated", kind: timestamp }      # incremental sync
    map:
      id: "jira:issue:{{record.key}}"
      title: "{{record.key}} {{record.fields.summary}}"
      body: "{{record.fields.description | adf_to_text}}"
      url: "https://{{config.site}}/browse/{{record.key}}"
      author: "{{record.fields.reporter.emailAddress}}"
      updated_at: "{{record.fields.updated}}"
      fields: { status: "$.fields.status.name", project: "$.fields.project.key" }
    acl:
      from: project_permissions          # a named resolver (see below)
      args: { project: "$.fields.project.key" }
    links:                               # explicit edges, before ontology extraction
      - { type: ASSIGNED_TO, to: "person:{{record.fields.assignee.emailAddress}}" }
      - { type: IN_PROJECT,  to: "jira:project:{{record.fields.project.key}}" }
schedule: { every: 5m }
webhooks:
  - { event: "jira:issue_updated", stream: issues, id: "$.issue.key" }
deletes: { strategy: reconcile, every: 24h }   # find items gone at the source
rate_limit: { requests_per_second: 10, retry_after_header: Retry-After }
```

- **Runtime** (existing `loams-connector-http`, extended): HTTP client, auth (API key, OAuth2 with refresh, GitHub App, Slack bot token), pagination (cursor, token, link header, offset), JSONPath + a small template language (minijinja) with filters (`adf_to_text`, `markdown_to_text`, `html_to_text`, `slack_mrkdwn`), cursors, rate limits with backoff, webhook receiver with signature checks.
- **Sink is always the Loams log** (D2721): each record is a CloudEvent on stream `connector.<instance>.<stream>`, idempotent by `id` + source version. `loams-link` applies it exactly once into the collection, the graph and the `_acl` field. Retries, replays and re-indexing (for a new embedding model) are replays of the log.
- **State** (cursors, tokens) is stored in engine metadata, encrypted with a server key (D2722). Credentials never leave the server.
- **Rust connectors** implement the same `Source` trait for what YAML cannot express: Git (clone, walk commits and files, language-aware chunking), file formats (PDF, Office via extractors). A YAML file can call a Rust step by name (`step: git.walk`) (D2723).
- **ACL resolvers** are named Rust or YAML sub-flows (`project_permissions`, `channel_members`, `repo_collaborators`) that turn source permissions into principals (`user:email`, `group:…`). They also sync group membership into OpenFGA, so group changes do not need a re-index (D2724).
- **Instances**: one YAML connector, many configured instances (two Slack workspaces, three GitHub orgs). Each instance writes to its own collection by default (`github-acme`), or to a shared one.
- The existing `connectors/registry` catalogue stays as the catalogue layer. It is generated from `connectors/registry/catalog.csv`; a new column links an entry to its runnable profile, and the generator writes it into the YAML.
- Testing: each connector ships recorded fixtures in `conformance/connectors/fixtures/<name>` (as today); a test command replays them and checks mapped documents, ACLs and links.

**First connectors (D2725):** GitHub (repos, issues, PRs, discussions, code via Git), Git (any remote, codebases), Slack (public channels and threads; private channels and DMs opt-in per workspace, D2732), Jira. Then Confluence, Google Drive, Notion, Linear.

### 4.2 Automatic ontology and graph (D2726, D2727)

After `loams-link` writes a document, an **extractor** (a link target, async, replayable) builds the graph:

1. **Explicit links** from the connector YAML (`links:`) — cheap and exact; written first.
2. **Entity extraction** with an LLM over each chunk: people, teams, repos, services, tickets, customers, decisions, incidents, and relations between them.
3. **Ontology**: a per-namespace schema of entity types and relation types. Loams **proposes** one from a sample of the data (with a built-in starter for engineering orgs); an admin edits and approves it in the console (D2726). Extraction is constrained to the approved types; unknown types are logged as suggestions, not written.
4. **Entity resolution**: merge `alice@acme.com` (Jira), `U024BE7LH` (Slack) and `alice` (GitHub) into one `Person` by email and identity-provider mapping first, then by model-assisted matching with a confidence threshold; merges are reversible (D2727).
5. Every extracted node and edge carries the source document id and an `_acl` (§87 D2706).

The extractor calls models through the AI gateway (§87 §4.6, Bifrost) or a local model; cost is bounded by per-namespace budgets in the gateway and by only re-extracting changed chunks.

### 4.3 Permissions end to end (D2728)

- **Identity**: Zitadel (or any OIDC provider through Zitadel) is the company identity. `loams-identity-sync` keeps users and groups in OpenFGA.
- **Source identities** are mapped to company users by verified email; unmapped source users become `external:<source>:<id>` principals, which match nobody until mapped.
- **Per item**: connectors write `_acl`; the engine filters on it (§87 §4.4).
- **Chat**: the agent's search tool calls the engine with the **user's own token**, so the agent can only see what the user can see. The agent never gets a service key (D2728).
- **Model providers (D2733)**: search results the chat agent reads go to that agent's model provider under the employee's own account, and the extractor sends indexed text to the configured model. This is a **documented warning** in the admin guide and on the Connectors page, not an enforced policy (owner). Admins who want control point the extractor at a local model through the gateway, and can ask employees to point their agents at the gateway too.
- **Verification**: a permission test suite per connector (fixtures with users who can and cannot see each item) runs in CI.

### 4.4 Chat: Studio threads with a Loams search tool (D2729, D2730)

The chat is the current Studio thread UI in Loams Desktop, unchanged in how agents run: the user picks Claude Code, Codex, opencode or another supported agent, logged in with their own account.

- **Search mode** (D2729): a thread kind that hides the coding panels (diff, terminal, git, preview), runs the agent in a scratch working directory with no repository, and gives it a system prompt: answer from Loams, cite every claim.
- **Loams tools** added to the MCP server in `loams-agentd-mcp` (D2730). This is a new remote path: the tools call the company engine over HTTPS with the desktop's OIDC session, while the existing tools keep talking to local agentd:
  - `loams_search(query, collections?, filters?, expand_hops?)` → hits with passages, citation ids, and the reached subgraph (§87 unified query).
  - `loams_get_document(id)` → full text, metadata, links.
  - `loams_graph(query)` → a read-only GQL/Cypher query, permission-filtered.
  - `loams_list_collections()`.
- **Citations**: tool results carry stable ids (`[1]`, `[2]`); the UI renders the agent's `[n]` markers as chips that open the passage in a side panel with a link to the source.
- **Shared server**: `loams-agentd` keeps running per user on the desktop (as today); only the MCP tools talk to the company engine, with the desktop's OIDC session.

### 4.5 Browse pages (D2731)

Next to Chat in the desktop's left navigation, shared with the engine console (`/ui/`) through the console plugin host:

- **Collections**: count, size, last sync, errors, embedding model; open one.
- **Documents**: search and filter, open a document (rendered text, fields, source link, permissions shown as "visible to", graph neighbours).
- **Connectors** (admins): add (one-click OAuth), configure, pause, re-sync, health, rate-limit state, last error, per-stream cursor.
- **Graph**: entity pages (a person: their tickets, PRs, channels), and an explorer from any document or entity. Later phase.
- **Ontology** (admins): approve and edit entity and relation types; review merge suggestions.

### 4.6 Installation

A company `compose.yaml` (and Helm chart): Loams engine (§87 image), Bifrost (AI gateway), Zitadel, OpenFGA, and Postgres for Zitadel. Loams Desktop asks for the server URL on first run and signs in with OIDC.

## 5. Approaches considered

**Ingestion backbone** (owner chose A).
- **A. Connectors write to the Loams log; `loams-link` applies** (chosen, D2721). Nothing new to run; replay and exactly-once already exist.
- B. Iggy in front of the log. Rust, single binary, `loams-iggy-sink` exists; a second store for no gain at our volume. Reconsider only for bursty webhooks.
- C. Apache Fluss. JVM plus coordinator, built for Flink, which was cut.

**Connector definition.**
- **Extend the existing YAML profile framework in `fabric/`, with Rust escape hatches** (chosen, D2720, D2723). Most of the runtime, 35 profiles and fixtures already exist.
- A new runtime and format. Cleaner names; throws away working code and fixtures.
- Rust-only connectors. Most flexible; every new connector needs a release.
- Run Airbyte or Singer connectors. Hundreds exist; needs Docker-in-Docker or Python, no permission model, no incremental-ACL story.

**Answering.**
- **The user's agent CLI + a Loams MCP search tool** (chosen, owner). No new LLM runtime; users keep their model choice; permissions follow the user's token.
- A built-in RAG endpoint in the engine (`loams-llm`). Faster, deterministic; can be added later for the console and for API users without an agent (Q1710).

## 6. Phases (plan ES1)

1. **ES1-A — Extend the connector framework** in `fabric/`: log sink, search keys in `loams.flow/v1` (`map`, `acl`, `links`, `deletes`), OAuth2 one-click, encrypted state, fixture tests.
2. **ES1-B — GitHub and Git** connectors with ACLs; Collections and Documents pages.
3. **ES1-C — Chat search mode**: MCP tools, citations UI, server URL + OIDC sign-in in Desktop.
4. **ES1-D — Slack and Jira**, OAuth one-click, webhooks, delete reconciliation, Connectors page.
5. **ES1-E — Ontology and graph**: explicit links, extraction, ontology approval, entity resolution, graph expansion in chat, Graph pages.
6. **ES1-F — More connectors** (Confluence, Google Drive, Notion, Linear) and the company install bundle.

Depends on §87: SE1-A (image) and SE1-B (permissions) before ES1-B ships to anyone; SE1-D (unified query) before ES1-C.

## 7. Decisions (reserved D2720–D2739)

- **D2720** Connectors are YAML profiles run by the existing Rust connector framework in `fabric/` (`loams-connector-sdk`, `loams-connector-http`), extended (owner: "like camel in rust … with yaml").
- **D2721** Search connectors write only to the Loams log through a new `LogWriter`; `loams-link` applies to collection, graph and ACLs; no Iggy in the path (owner chose A).
- **D2722** Connector credentials and cursors live on the server, encrypted.
- **D2723** Rust `Source` trait and named Rust steps for what YAML cannot express.
- **D2724** ACL resolvers sync group membership to OpenFGA; documents store principals.
- **D2725** First connectors: GitHub, Git, Slack, Jira.
- **D2726** Ontology: proposed automatically, approved by an admin, extraction constrained to it.
- **D2727** Entity resolution by verified identity first, model-assisted with a threshold second, reversible.
- **D2728** The chat agent searches with the user's own token, never a service key.
- **D2729** Search mode thread kind in Studio hides coding panels.
- **D2730** Loams tools through `loams-agentd-mcp`.
- **D2731** Browse pages shared between Desktop and the engine console.
- **D2733** Data reaching model providers is a documented warning, not an enforced policy (owner).
- **D2732** Slack DMs and private channels are indexed only when an admin opts in per workspace; always permission-filtered (owner, 2026-12-09).

## 8. Open questions (reserved Q1710–Q1719)

- **Q1710** Add a built-in answer endpoint later for users without an agent CLI?
- **Q1712** Product name for the enterprise search app (keep "Loams Desktop"?).
