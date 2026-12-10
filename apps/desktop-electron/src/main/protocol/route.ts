import type { ServerEntry } from "../../shared/contracts";
import { rendererMayCall } from "../agentd/allowlist";

/** Where a proxied loams-app://console request goes. Pure: no electron. */
export type Route =
	| { kind: "forward"; target: string; pathname?: string }
	| {
			kind: "reject";
			status: number;
			body: { code: string; message: string };
	  };

/** Proxy requests to the active server, once the local engine has an address. */
export function routeRequest(server: ServerEntry): Route {
	if (server.kind === "local" && server.url === "")
		return reject(503, "engine_not_ready", "the local engine is not ready yet");
	return { kind: "forward", target: server.url };
}

const reject = (status: number, code: string, message: string): Route => ({
	kind: "reject",
	status,
	body: { code, message },
});

/**
 * Where a loams-app://console/loams.agentd.v1.* request goes (SD1 Task 5,
 * §53 §6.2): the daemon's loopback Connect listener, whatever server is
 * active. A method the renderer may not call is a 403 `forbidden_method`,
 * decided before the daemon is looked up; no running daemon is a 503
 * `agentd_unavailable`.
 */
export function routeAgentd(
	pathname: string,
	connectUrl: () => string | null,
): Route {
	if (!rendererMayCall(pathname))
		return reject(
			403,
			"forbidden_method",
			"This daemon method is not available to the console.",
		);
	const target = connectUrl();
	if (!target)
		return reject(
			503,
			"agentd_unavailable",
			"Background agents are not running.",
		);
	return { kind: "forward", target };
}
