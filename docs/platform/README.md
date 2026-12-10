# Platform: deployment runbooks

This folder holds the runbooks for the identity provider and the private network that a Loams deployment uses. The metering, billing, hosted-cloud and protocol-gateway design documents that used to live here were removed when the product was cut down to enterprise search and chat (2026-12-09); they remain at the tags `archive/main-2026-12-09` and `archive/dev-2026-12-09`.

| Path | What |
|---|---|
| [`deploy/zitadel.md`](deploy/zitadel.md) | Zitadel at `auth.loams.dev` (planned, IA1) |
| [`deploy/tailnet.md`](deploy/tailnet.md) | The tailnet: policy as code, Tailscale and Headscale |
| [`deploy/headscale.md`](deploy/headscale.md) | Headscale, the self-hosted control server |
| [`../../deploy/tailnet`](../../deploy/tailnet) | The tailnet deploy files those runbooks use |

The identity provider is Zitadel ([design 76](../design/76-identity-and-authorization.md), D1600). Until Zitadel at `auth.loams.dev` is live, installs use built-in single-org mode or any OIDC issuer.
