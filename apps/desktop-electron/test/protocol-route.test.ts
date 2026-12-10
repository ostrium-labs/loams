import { describe, expect, it, vi } from "vite-plus/test";
import { proxyRequest } from "../src/main/protocol/proxy";
import { routeRequest } from "../src/main/protocol/route";
import type { ServerEntry } from "../src/shared/contracts";

const local: ServerEntry = {
	id: "local",
	name: "This computer",
	kind: "local",
	url: "http://127.0.0.1:8084",
};
const remote: ServerEntry = {
	id: "r",
	name: "Prod",
	kind: "remote",
	url: "https://loams.example",
};
describe("routeRequest", () => {
	it("remote_search_and_admin_routes_carry_the_same_auth", async () => {
		const seen: Request[] = [];
		const fetchImpl = vi.fn(async (r: Request) => {
			seen.push(r);
			return new Response('{"kind":"promise.get"}', {
				headers: { "content-type": "application/json" },
			});
		});
		const send = async (path: string) => {
			const route = routeRequest(remote);
			if (route.kind !== "forward") throw new Error("expected forward");
			await proxyRequest(
				new Request(`loams-app://console${path}`, {
					method: "POST",
					body: "{}",
					headers: {
						cookie: "loams_session=s1",
						authorization: "Bearer lk_remote",
					},
				}),
				route.target,
				fetchImpl as unknown as typeof fetch,
				route.pathname,
			);
		};
		await send("/v1/namespaces/default/query");
		await send("/api/v1/whoami");
		expect(seen.map((r) => r.url)).toEqual([
			"https://loams.example/v1/namespaces/default/query",
			"https://loams.example/api/v1/whoami",
		]);
		for (const r of seen) {
			expect(r.headers.get("cookie")).toBe("loams_session=s1");
			expect(r.headers.get("authorization")).toBe("Bearer lk_remote");
			expect(r.headers.get("origin")).toBe("https://loams.example");
		}
	});

	it("active_servers_are_forwarded_and_local_startup_is_503", () => {
		expect(routeRequest(remote)).toEqual({ kind: "forward", target: remote.url });
		expect(routeRequest(local)).toEqual({ kind: "forward", target: local.url });
		expect(routeRequest({ ...local, url: "" })).toMatchObject({
			status: 503,
			body: { code: "engine_not_ready" },
		});
	});

	it("forward_keeps_query_and_rewrites_path_without_following_redirects", async () => {
		const fetchImpl = vi.fn(
			async (_r: Request) =>
				new Response(null, {
					status: 302,
					headers: { location: "https://x.example/" },
				}),
		);
		const req = new Request("loams-app://console/durable/?a=1", {
			method: "POST",
			body: "{}",
		});
		const res = await proxyRequest(
			req,
			"http://127.0.0.1:8001",
			fetchImpl as never,
			"/",
		);
		const sent = fetchImpl.mock.calls[0]?.[0] as Request;
		expect(sent.url).toBe("http://127.0.0.1:8001/?a=1");
		expect(sent.redirect).toBe("manual");
		expect(res.status).toBe(302);
	});
});
