import { spawn } from "node:child_process";
import { EventEmitter } from "node:events";
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough } from "node:stream";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";
import { engineArgs } from "../src/main/engine/binary";
import { RotatingLog } from "../src/main/engine/log-rotate";
import { reservePorts } from "../src/main/engine/ports";
import { EngineSupervisor } from "../src/main/engine/supervisor";

const FAKE = fileURLToPath(
	new URL("./fixtures/fake-engine.mjs", import.meta.url),
);
const scratch = () => mkdtempSync(join(tmpdir(), "engine-test-"));

class FakeChild extends EventEmitter {
	stdout = new PassThrough();
	stderr = new PassThrough();
	exitCode: number | null = null;
	signalCode: string | null = null;
	pid = 4242;
	signals: string[] = [];
	constructor(private readonly dieOn: string[] = ["SIGTERM", "SIGKILL"]) {
		super();
	}
	kill(sig: string = "SIGTERM"): boolean {
		this.signals.push(sig);
		if (this.dieOn.includes(sig)) this.die(null);
		return true;
	}
	die(code: number | null): void {
		this.exitCode = code ?? 0;
		this.emit("exit", code, null);
	}
}

// oxlint-disable-next-line typescript/no-explicit-any -- test double
const asSpawn = (f: (...a: any[]) => unknown) => f as unknown as typeof spawn;
const noFetch = (async () => {
	throw new Error("down");
}) as unknown as typeof fetch;

function deps(over: Record<string, unknown> = {}) {
	const dir = scratch();
	return {
		spawn: asSpawn(() => new FakeChild()),
		binary: () => "/bin/engine",
		dataDir: join(dir, "data"),
		logFile: join(dir, "engine.log"),
		fetch: noFetch,
		now: () => 0,
		sleep: () => Promise.resolve(),
		...over,
	} as ConstructorParameters<typeof EngineSupervisor>[0];
}

const until = async (f: () => boolean, ms = 8000) => {
	const t = Date.now();
	while (!f()) {
		if (Date.now() - t > ms) throw new Error("timeout");
		await new Promise((r) => setTimeout(r, 10));
	}
};

describe("engine", () => {
	it("reserves_distinct_ports", async () => {
		const p = await reservePorts(5);
		expect(new Set(p).size).toBe(5);
		for (const x of p) expect(x).toBeGreaterThan(0);
	});

	it("engine_args_exact", () => {
		expect(engineArgs({ dataDir: "/d", ports: { http: 1, flight: 2, es: 3 } })).toEqual([
			"dev", "--data-dir", "/d", "--listen", "127.0.0.1:1",
			"--flight-sql-listen", "127.0.0.1:2", "--es-listen", "127.0.0.1:3",
			"--no-qdrant",
		]);
	});

	it("ready_with_fake_engine", async () => {
		const sup = new EngineSupervisor(
			deps({
				spawn: asSpawn((_c: string, a: string[], o: object) =>
					spawn(process.execPath, [FAKE, ...a], o),
				),
				binary: () => process.execPath,
				fetch,
				sleep: (ms: number) => new Promise((r) => setTimeout(r, ms)),
				now: Date.now,
			}),
		);
		sup.start();
		await until(() => sup.state().phase === "ready");
		const s = sup.state();
		if (s.phase !== "ready") throw new Error("not ready");
		expect(s.url).toMatch(/^http:\/\/127\.0\.0\.1:\d+$/);
		const pid = s.pid;
		await sup.stop();
		expect(sup.state().phase).toBe("stopped");
		expect(() => process.kill(pid, 0)).toThrow();
	});

	it("disposed_supervisor_ignores_start_and_restart", async () => {
		const seen: string[][] = [];
		const sup = new EngineSupervisor(
			deps({
				spawn: asSpawn((_c: string, a: string[]) => {
					seen.push(a);
					return new FakeChild();
				}),
				fetch: (async () => ({ ok: true })) as unknown as typeof fetch,
			}),
		);
		sup.start();
		await until(() => sup.state().phase === "ready");
		const disposing = sup.dispose();
		await disposing;
		sup.start();
		await new Promise((r) => setTimeout(r, 30));
		expect(sup.state().phase).toBe("stopped");
		expect(seen).toHaveLength(1);
		await sup.dispose(); // idempotent
	});

	it("missing_binary_is_failed_not_thrown", async () => {
		const sup = new EngineSupervisor(deps({ binary: () => null }));
		sup.start();
		await until(() => sup.state().phase === "failed");
		const s = sup.state();
		expect(s.phase === "failed" && s.reason).toMatch(/not found/);
	});

	it("crash_loop_stops_after_five", async () => {
		let spawns = 0;
		const sleeps: number[] = [];
		const sup = new EngineSupervisor(
			deps({
				spawn: asSpawn(() => {
					spawns++;
					const c = new FakeChild();
					queueMicrotask(() => c.die(1));
					return c;
				}),
				sleep: async (ms: number) => {
					sleeps.push(ms);
				},
			}),
		);
		sup.start();
		await until(() => sup.state().phase === "failed");
		expect(spawns).toBe(6);
		expect(sleeps.filter((s) => s >= 1000)).toEqual([
			1000, 2000, 4000, 8000, 16000,
		]);
	});

	it("stop_kills_after_grace", async () => {
		const child = new FakeChild(["SIGKILL"]);
		let release: () => void = () => {};
		const graceGate = new Promise<void>((r) => {
			release = r;
		});
		const sup = new EngineSupervisor(
			deps({
				spawn: asSpawn(() => child),
				fetch: (async () => ({ ok: true })) as unknown as typeof fetch,
				sleep: (ms: number) => (ms === 5000 ? graceGate : Promise.resolve()),
				platform: "linux", // SIGKILL; Windows uses taskkill (next test)
			}),
		);
		sup.start();
		await until(() => sup.state().phase === "ready");
		const p = sup.stop();
		await until(() => child.signals.length > 0);
		expect(child.signals).toEqual(["SIGTERM"]);
		release();
		await p;
		expect(child.signals).toEqual(["SIGTERM", "SIGKILL"]);
		expect(sup.state().phase).toBe("stopped");
	});

	it("stop_taskkills_the_tree_after_grace_on_windows", async () => {
		const child = new FakeChild([]);
		const spawned: string[][] = [];
		let release: () => void = () => {};
		const graceGate = new Promise<void>((r) => {
			release = r;
		});
		const sup = new EngineSupervisor(
			deps({
				spawn: asSpawn((c: string, a: string[]) => {
					spawned.push([c, ...a]);
					if (c !== "taskkill") return child;
					child.die(1);
					return new FakeChild();
				}),
				fetch: (async () => ({ ok: true })) as unknown as typeof fetch,
				sleep: (ms: number) => (ms === 5000 ? graceGate : Promise.resolve()),
				platform: "win32",
			}),
		);
		sup.start();
		await until(() => sup.state().phase === "ready");
		const p = sup.stop();
		await until(() => child.signals.length > 0);
		release();
		await p;
		expect(child.signals).toEqual(["SIGTERM"]);
		expect(spawned.at(-1)).toEqual(["taskkill", "/pid", "4242", "/T", "/F"]);
		expect(sup.state().phase).toBe("stopped");
	});

	it("env_scrubbed_of_secrets", async () => {
		let env: NodeJS.ProcessEnv = {};
		const sup = new EngineSupervisor(
			deps({
				spawn: asSpawn(
					(_c: string, _a: string[], o: { env: NodeJS.ProcessEnv }) => {
						env = o.env;
						return new FakeChild();
					},
				),
				fetch: (async () => ({ ok: true })) as unknown as typeof fetch,
				env: {
					PATH: "/usr/bin",
					LOAMS_ADMIN_TOKEN: "x",
					GITHUB_SECRET: "x",
					OPENAI_API_KEY: "x",
					LOAMS_LOG: "debug",
				},
			}),
		);
		sup.start();
		await until(() => sup.state().phase === "ready");
		expect(Object.keys(env).sort()).toEqual(["LOAMS_LOG", "PATH"]);
	});

	it("log_rotates_at_limit", () => {
		const f = join(scratch(), "engine.log");
		const log = new RotatingLog(f, 100, 2);
		for (let i = 0; i < 10; i++) log.write("x".repeat(40));
		expect(existsSync(`${f}.1`)).toBe(true);
		expect(existsSync(`${f}.2`)).toBe(true);
		expect(existsSync(`${f}.3`)).toBe(false);
		expect(readFileSync(f, "utf8").length).toBeLessThanOrEqual(100);
	});

	it("readiness_hung_request_times_out_to_failed", async () => {
		let clock = 0;
		let sawSignal = false;
		const hung = ((_u: string, init?: RequestInit) => {
			sawSignal = !!init?.signal;
			return new Promise((_res, rej) => {
				init?.signal?.addEventListener("abort", () => {
					clock += 61_000; // the deadline passes while the request hangs
					rej(new Error("aborted"));
				});
			});
		}) as unknown as typeof fetch;
		const sup = new EngineSupervisor(deps({ fetch: hung, now: () => clock }));
		sup.start();
		await until(() => sup.state().phase === "failed", 8000);
		expect(sawSignal).toBe(true);
		const st = sup.state();
		expect(st.phase === "failed" && st.reason).toMatch(/did not become ready/);
	}, 15000);

	it("stale_run_cannot_overwrite_new_state", async () => {
		let rejectFirst: (e: Error) => void = () => {};
		let calls = 0;
		const sup = new EngineSupervisor(
			deps({
				spawn: asSpawn(() => new FakeChild()),
				fetch: (() => {
					calls++;
					return calls === 1
						? new Promise<Response>((_r, rej) => { rejectFirst = rej; })
						: new Promise<Response>(() => {});
				}) as typeof fetch,
			}),
		);
		sup.start();
		await until(() => calls === 1);
		await sup.stop();
		sup.start();
		await until(() => calls === 2);
		rejectFirst(new Error("late boom"));
		await new Promise((r) => setTimeout(r, 50));
		expect(sup.state().phase).toBe("starting");
	});

	it("unexpected_throw_in_run_goes_to_failed", async () => {
		const sup = new EngineSupervisor(
			deps({
				binary: () => {
					throw new Error("kaboom");
				},
			}),
		);
		sup.start();
		await until(() => sup.state().phase === "failed");
		const st = sup.state();
		expect(st.phase === "failed" && st.reason).toMatch(/kaboom/);
	});

	it("log_dir_unwritable_degrades", () => {
		const dir = scratch();
		const blocker = join(dir, "file");
		writeFileSync(blocker, "x");
		const log = new RotatingLog(join(blocker, "sub", "engine.log"));
		expect(() => log.write("hello")).not.toThrow();
	});
});
