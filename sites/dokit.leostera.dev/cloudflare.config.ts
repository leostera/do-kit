// dokit.leostera.dev: the public do-kit website, an assets-only Worker (no script) serving the
// static pages `bun run build` writes to dist/. Only on its custom domain: workers.dev and
// preview URLs are off. Unknown paths get dist/404.html.
import { defineConfig } from "cf/config";

// Leo's personal account, which owns the leostera.dev zone; its cf profile is "default", so
// `bun run deploy` runs `cf --profile default deploy ./dist`. Public by Leo's decision: no Access.
const ACCOUNT_ID = "0f436d2aabf1f872be90b8dd9d5715e6";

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
