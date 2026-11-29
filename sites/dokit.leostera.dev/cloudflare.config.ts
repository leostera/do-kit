// dokit.leostera.dev: the public do-kit website, an assets-only Worker (no script) serving the
// static pages `bun run build` writes to dist/. Only on its custom domain: workers.dev and
// preview URLs are off. Unknown paths get dist/404.html.
import { defineConfig } from "cf/config";

// TODO(Leo): the ID of the account that owns the leostera.dev zone (Leo's personal account), and
// the cf profile that reaches it, for `cf --profile <profile> deploy ./dist`. Not lostera: that
// profile's lostera-individual-account has no leostera.dev zone. Also pending: whether the site
// is public with no Access. Until the ID is set, any cf command that loads this config stops here.
const ACCOUNT_ID: string | undefined = undefined;
if (!ACCOUNT_ID) throw new Error("cloudflare.config.ts: set ACCOUNT_ID to the account that owns leostera.dev (see the TODO)");

export default defineConfig({
  accountId: ACCOUNT_ID,
  worker: {
    name: "dokit-site",
    compatibilityDate: "2026-11-29",
    workersDev: false,
    previewUrls: false,
    domains: ["dokit.leostera.dev"],
    assets: { notFoundHandling: "404-page", htmlHandling: "auto-trailing-slash" },
    observability: { enabled: true, headSamplingRate: 0.01, logs: { enabled: true, headSamplingRate: 0.01 } },
  },
});
