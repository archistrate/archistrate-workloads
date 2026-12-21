// License gate and notices for the console's npm dependencies
// (docs/adr/0002-workload-images.md, decision 8: "the npm equivalent" of cargo deny).
//
//   node scripts/licenses.mjs                 check every package against ALLOW
//   node scripts/licenses.mjs --notices <dir> also write NPM-PACKAGES.tsv and the license
//                                             texts of the bundled (non-dev) packages
// Reads package-lock.json and node_modules (run after `npm ci`). No dependencies.
import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

// A new license needs a reviewed addition here (as in deny.toml). ALLOW gates
// what the image ships (the bundled, non-dev packages); build-time tools are
// never distributed, so they may also be MPL-2.0 (Vite's lightningcss).
const ALLOW = new Set(["MIT", "Apache-2.0", "ISC", "BSD-2-Clause", "BSD-3-Clause", "0BSD", "BlueOak-1.0.0", "CC0-1.0", "MIT-0"]);
const BUILD_ALLOW = new Set([...ALLOW, "MPL-2.0"]);

const root = new URL("..", import.meta.url).pathname;
const lock = JSON.parse(readFileSync(join(root, "package-lock.json"), "utf8"));
const args = process.argv.slice(2);
const noticesDir = args[0] === "--notices" ? args[1] : undefined;

// An SPDX expression is allowed when one OR branch consists only of allowed ids.
function allowed(expr, allow) {
  if (!expr) return false;
  return expr
    .replace(/[()]/g, "")
    .split(/\s+OR\s+/)
    .some((branch) => branch.split(/\s+AND\s+/).every((id) => allow.has(id.trim())));
}

const failures = [];
const bundled = [];
for (const [path, pkg] of Object.entries(lock.packages)) {
  if (path === "") continue;
  const name = path.replace(/^.*node_modules\//, "");
  const license = typeof pkg.license === "string" ? pkg.license : undefined;
  const shipped = !pkg.dev && !pkg.devOptional;
  if (!allowed(license, shipped ? ALLOW : BUILD_ALLOW)) {
    failures.push(`${name}@${pkg.version}${shipped ? "" : " (build tool)"}: ${license ?? "no license field"}`);
  }
  if (shipped && !pkg.optional) bundled.push({ path, name, version: pkg.version, license });
}

if (failures.length > 0) {
  console.error(`License check failed (shipped: ${[...ALLOW].join(", ")}; build tools also MPL-2.0):`);
  for (const f of failures) console.error(`  ${f}`);
  process.exit(1);
}
console.log(`licenses ok: ${Object.keys(lock.packages).length - 1} packages, ${bundled.length} bundled`);

if (noticesDir) {
  mkdirSync(noticesDir, { recursive: true });
  const rows = bundled.map((b) => [b.name, b.version, b.license].join("\t")).sort();
  writeFileSync(join(noticesDir, "NPM-PACKAGES.tsv"), rows.join("\n") + "\n");
  for (const b of bundled) {
    const dir = join(root, b.path);
    const file = existsSync(dir) ? readdirSync(dir).find((f) => /^(LICEN[CS]E|COPYING)/i.test(f)) : undefined;
    if (!file) {
      console.error(`Error: no license file in ${b.path}`);
      process.exit(1);
    }
    writeFileSync(join(noticesDir, `LICENSE-npm-${b.name.replace("/", "__")}.txt`), readFileSync(join(dir, file)));
  }
  console.log(`notices for ${bundled.length} bundled packages in ${noticesDir}`);
}
