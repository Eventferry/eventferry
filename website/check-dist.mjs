// Checks the built site for what search engines and AI tools read. Run it after `pnpm build`.
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const SITE = "https://eventferry.github.io/eventferry/";
const DIST = fileURLToPath(new URL(".vitepress/dist/", import.meta.url));
const read = (file) => readFileSync(join(DIST, file), "utf8");
const decode = (s) =>
  s.replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&amp;/g, "&");
const attr = (html, re) => decode(html.match(re)?.[1] ?? "");

const errors = [];
const check = (ok, where, message) => ok || errors.push(`${where}: ${message}`);

/** The file GitHub Pages serves for a URL of this site. */
const served = (url) => {
  const path = decodeURI(url.slice(SITE.length)).replace(/[?#].*$/, "");
  return [path, `${path}.html`, join(path, "index.html")].some((p) => /\.\w+$/.test(p) && existsSync(join(DIST, p)));
};

const pages = [...read("sitemap.xml").matchAll(/<loc>(.*?)<\/loc>/g)].map((m) => m[1]);
const htmlFiles = readdirSync(DIST, { recursive: true }).filter((f) => /^(?!404\.html|google[0-9a-f]+\.html|(.*\/)?\._).*\.html$/.test(f));
check(pages.length === htmlFiles.length, "sitemap.xml", `lists ${pages.length} pages, the build has ${htmlFiles.length}`);

const llms = read("llms.txt");
const llmsFull = read("llms-full.txt");
const ids = new Map(); // page URL -> the ids a "#anchor" can point to
const links = [];
const seen = { title: new Map(), description: new Map() };

for (const url of pages) {
  const path = url.slice(SITE.length);
  const page = `/${path}`;
  const html = read(path === "" || path.endsWith("/") ? `${path}index.html` : `${path}.html`);
  const title = attr(html, /<title>(.*?)<\/title>/);
  const description = attr(html, /<meta name="description" content="(.*?)"/);

  check(title.length <= 60, page, `title has ${title.length} characters, 60 at most: ${title}`);
  check(description.length >= 50 && description.length <= 160, page, `description has ${description.length} characters, 50 to 160 wanted`);
  for (const [kind, text] of Object.entries({ title, description })) {
    check(!seen[kind].has(text), page, `same ${kind} as ${seen[kind].get(text)}`);
    seen[kind].set(text, page);
  }
  ids.set(url, new Set([...html.matchAll(/ id="(.*?)"/g)].map((m) => decode(m[1]))));
  for (const [, href] of html.matchAll(/<a [^>]*?href="([^"]+)"/g)) links.push([page, new URL(decode(href), url)]);
  check(html.match(/<h1[ >]/g)?.length === 1, page, "needs exactly one <h1>");
  check(attr(html, /<link rel="canonical" href="(.*?)"/) === url, page, "canonical URL is not the page's own URL");

  const markdown = attr(html, /<link rel="alternate" type="text\/markdown" href="(.*?)"/);
  check(markdown.startsWith(SITE) && served(markdown), page, `its Markdown copy is missing: ${markdown}`);
  check(llmsFull.includes(`<!-- Source: ${url} -->`), page, "is not in llms-full.txt");

  const graph = JSON.parse(html.match(/<script type="application\/ld\+json">(.*?)<\/script>/s)?.[1] ?? "{}")["@graph"] ?? [];
  const article = graph.find((node) => node["@type"] === "TechArticle");
  check(path === "" || article?.url === url, page, "has no TechArticle for its own URL");
  const software = path.startsWith("rust/") ? `${SITE}rust/#software` : `${SITE}#software`;
  check(path === "" || article?.about["@id"] === software, page, `is not about ${software}`);
  for (const crumb of graph.find((node) => node["@type"] === "BreadcrumbList")?.itemListElement ?? [])
    check(pages.includes(crumb.item), page, `breadcrumb leads nowhere: ${crumb.item}`);
}

for (const [page, target] of links.filter(([, target]) => target.href.startsWith(SITE))) {
  const known = ids.get(target.origin + target.pathname);
  check(known || served(target.href), page, `dead link: ${target.pathname}`);
  check(!known || !target.hash || known.has(decodeURIComponent(target.hash.slice(1))), page, `dead anchor: ${target.pathname}${target.hash}`);
}

for (const [url] of llms.matchAll(/https:\/\/eventferry\.github\.io\/eventferry\/(?:[^\s)>\]<,]*[\w/])?/g))
  check(served(url), "llms.txt", `dead link: ${url}`);

if (errors.length > 0) {
  console.error(errors.join("\n"));
  process.exit(1);
}
console.log(`${pages.length} pages checked, no problems.`);
