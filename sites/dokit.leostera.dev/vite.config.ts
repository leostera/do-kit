// The site is rendered by src/build/site.ts into one HTML file per page, then Vite bundles the
// styles and the client script those pages load. In dev, a change to the content, the figures or
// the benchmark results renders the pages again and reloads the browser.
import { mkdir, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { defineConfig, runnerImport, type Plugin } from "vite";

const root = import.meta.dirname;
const repo = resolve(root, "../..");
const siteEntry = join(root, "src/build/site.ts");
const watched = [join(root, "src/build"), join(root, "src/figures"), join(repo, "bench/results"), join(repo, "README.md")];

interface Page {
  readonly path: string;
  readonly html: string;
}

async function renderPages(): Promise<readonly Page[]> {
  const { module } = await runnerImport<{ renderSite(): Promise<readonly Page[]> }>(siteEntry);
  const pages = await module.renderSite();
  for (const page of pages) {
    const file = join(root, page.path);
    await mkdir(dirname(file), { recursive: true });
    await writeFile(file, page.html);
  }
  return pages;
}

function pages(): Plugin {
  return {
    name: "dokit-pages",
    async config() {
      const rendered = await renderPages();
      const input = Object.fromEntries(rendered.map((p) => [p.path.replace(/\/?index\.html$/, "").replace(/\.html$/, "") || "index", join(root, p.path)]));
      return { build: { rollupOptions: { input } } };
    },
    configureServer(server) {
      server.watcher.add(watched);
      server.watcher.on("change", async (file) => {
        if (!watched.some((dir) => file.startsWith(dir))) return;
        try {
          await renderPages();
          server.ws.send({ type: "full-reload" });
        } catch (error) {
          server.config.logger.error(`pages: ${(error as Error).stack ?? error}`);
        }
      });
    },
  };
}

export default defineConfig({
  appType: "mpa",
  plugins: [pages()],
  server: { fs: { allow: [repo] } },
  build: { outDir: "dist", emptyOutDir: true },
});
