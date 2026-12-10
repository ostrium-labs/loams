import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { inspect } from "node:util";
import { describe, expect, it } from "vite-plus/test";
import { Secret, Vault, type VaultCrypto } from "../src/main/factory/vault";

const xor = (available: boolean): VaultCrypto => ({
	available: () => available,
	encrypt: (s) => Buffer.from(Buffer.from(s).map((b) => b ^ 0x5a)),
	decrypt: (b) => Buffer.from(Buffer.from(b).map((x) => x ^ 0x5a)).toString(),
});
const dir = () => mkdtempSync(join(tmpdir(), "vault-"));

describe("vault", () => {
	it("round_trips_encrypted_and_hides_plaintext", () => {
		const file = join(dir(), "v.json");
		new Vault(file, xor(true)).set("agent:openai", "https://f.example", {
			token: "tok-ABC",
		});
		expect(readFileSync(file, "utf8")).not.toContain("tok-ABC");
		const again = new Vault(file, xor(true)).get("agent:openai");
		expect(again?.url).toBe("https://f.example");
		expect(again?.fields["token"]?.reveal()).toBe("tok-ABC");
	});

	it("vault_session_only_when_no_backend", () => {
		const file = join(dir(), "v.json");
		const v = new Vault(file, xor(false));
		v.set("agent:openai", "https://f.example", { token: "tok-ABC" });
		expect(v.persistent).toBe(false);
		expect(v.get("agent:openai")?.fields["token"]?.reveal()).toBe("tok-ABC");
		expect(existsSync(file)).toBe(false);
	});

	it("secret_never_stringifies", () => {
		const s = new Secret("hunter2");
		expect(`${s}`).toBe("[redacted]");
		expect(JSON.stringify({ s })).toBe('{"s":"[redacted]"}');
		expect(inspect(s)).toBe("[redacted]");
		expect(s.reveal()).toBe("hunter2");
	});

	it("remove_deletes_entry", () => {
		const file = join(dir(), "v.json");
		const v = new Vault(file, xor(true));
		v.set("agent:anthropic", "https://z", { apiKey: "k" });
		v.remove("agent:anthropic");
		expect(new Vault(file, xor(true)).get("agent:anthropic")).toBeUndefined();
	});

	it("undecryptable_entry_is_locked_and_kept_on_save", () => {
		const file = join(dir(), "v.json");
		const v1 = new Vault(file, xor(true));
		v1.set("agent:openai", "https://f.example", { token: "tok-A" });
		v1.set("agent:anthropic", "https://z.example", { apiKey: "k" });
		const before = JSON.parse(readFileSync(file, "utf8")) as Record<
			string,
			string
		>;
		// A keychain that can no longer open the OpenAI entry.
		const flaky: VaultCrypto = {
			...xor(true),
			decrypt: (b) => {
				const s = xor(true).decrypt(b);
				if (s.includes("tok-A")) throw new Error("bad key");
				return s;
			},
		};
		const v2 = new Vault(file, flaky);
		expect(v2.get("agent:openai")).toBeUndefined();
		expect(v2.isLocked("agent:openai")).toBe(true);
		expect(v2.isLocked("agent:anthropic")).toBe(false);
		// Saving another entry must not drop the locked ciphertext.
		v2.set("transfer:server1", "https://p.example", { apiKey: "p" });
		const after = JSON.parse(readFileSync(file, "utf8")) as Record<
			string,
			string
		>;
		expect(after["agent:openai"]).toBe(before["agent:openai"]);
		// With the old key it opens again.
		expect(
			new Vault(file, xor(true)).get("agent:openai")?.fields.token?.reveal(),
		).toBe("tok-A");
	});

	it("locked_entry_is_replaced_by_set_and_dropped_by_remove", () => {
		const file = join(dir(), "v.json");
		new Vault(file, xor(true)).set("agent:openai", "https://f", { token: "t" });
		const broken: VaultCrypto = {
			...xor(true),
			decrypt: () => {
				throw new Error("x");
			},
		};
		const v = new Vault(file, broken);
		expect(v.isLocked("agent:openai")).toBe(true);
		v.set("agent:openai", "https://g", { token: "new" });
		expect(v.isLocked("agent:openai")).toBe(false);
		expect(v.get("agent:openai")?.url).toBe("https://g");
		const w = new Vault(file, broken);
		expect(w.isLocked("agent:openai")).toBe(true);
		w.remove("agent:openai");
		expect(w.isLocked("agent:openai")).toBe(false);
		expect(JSON.parse(readFileSync(file, "utf8"))).toEqual({});
	});
});
