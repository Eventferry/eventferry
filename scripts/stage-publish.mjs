#!/usr/bin/env node
//
// stage-publish.mjs: the publish step of release.yml. Stages every public
// package whose current version has no git tag yet with `npm stage publish`.
// A staged version stays hidden until a maintainer approves it with 2FA on
// npmjs.com (Staged Packages tab) or with `npm stage approve <id>`.
//
// The git tag, not npm, records "already staged": a staged version is not
// visible to `npm view`, and release.yml runs this on every push to main.
// Each tag is pushed right after its package is staged, so a rerun after a
// failure skips what was already staged.
//
// `pnpm pack` builds the tarball so `workspace:*` becomes real versions.
// Prints `New tag: <name>@<version>` lines for changesets/action, which
// creates the GitHub releases from them.
//
// Usage: node scripts/stage-publish.mjs [--dry-run]
//   --dry-run  pass --dry-run to npm and create or push no tags
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const dryRun = process.argv.includes("--dry-run");

function run(cmd, args, options = {}) {
  return execFileSync(cmd, args, {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "inherit"],
    ...options,
  })?.trim() ?? "";
}

function publicPackages() {
  return readdirSync("packages")
    .map((name) => join("packages", name))
    .filter((dir) => existsSync(join(dir, "package.json")))
    .map((dir) => ({ dir, ...JSON.parse(readFileSync(join(dir, "package.json"), "utf8")) }))
    .filter((pkg) => !pkg.private);
}

function remoteTags() {
  const lines = run("git", ["ls-remote", "--tags", "origin"]).split("\n").filter(Boolean);
  return new Set(lines.map((line) => line.split("\t")[1].replace(/^refs\/tags\//, "").replace(/\^\{\}$/, "")));
}

function isOnNpm(name, version) {
  const result = spawnSync("npm", ["view", `${name}@${version}`, "version"], { encoding: "utf8" });
  if (result.status === 0) return result.stdout.trim() === version;
  if (/E404/.test(result.stderr)) return false;
  throw new Error(`npm view ${name}@${version} failed:\n${result.stderr}`);
}

function stage(pkg) {
  const dest = mkdtempSync(join(tmpdir(), "eventferry-stage-"));
  try {
    run("pnpm", ["pack", "--pack-destination", dest], { cwd: pkg.dir });
    const tarball = readdirSync(dest).find((file) => file.endsWith(".tgz"));
    if (!tarball) throw new Error(`pnpm pack wrote no tarball for ${pkg.name}`);
    // npm refuses a prerelease without --tag; use its id (1.0.0-beta.1 -> beta), as changesets' pre mode does.
    const prerelease = /-([a-z]+)/i.exec(pkg.version)?.[1] ?? (pkg.version.includes("-") ? "next" : null);
    const args = ["stage", "publish", join(dest, tarball), "--access", "public"];
    if (prerelease) args.push("--tag", prerelease);
    run("npm", dryRun ? [...args, "--dry-run"] : args, { stdio: "inherit" });
  } finally {
    rmSync(dest, { recursive: true, force: true });
  }
}

function tag(name) {
  if (dryRun) return;
  run("git", ["tag", name]);
  run("git", ["push", "origin", `refs/tags/${name}`]);
}

const tags = remoteTags();
for (const pkg of publicPackages()) {
  const name = `${pkg.name}@${pkg.version}`;
  if (tags.has(name)) continue;
  if (isOnNpm(pkg.name, pkg.version)) {
    console.log(`${name} is already on npm; tagging only.`);
  } else {
    stage(pkg);
    console.log(`Staged ${name}; approve it on npmjs.com to publish.`);
  }
  tag(name);
  console.log(`New tag: ${name}`);
}
