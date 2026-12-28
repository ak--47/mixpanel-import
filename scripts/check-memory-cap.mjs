#!/usr/bin/env node
// Checks every MEMORY.md in a repo against its word cap.
// Usage: node scripts/check-memory-cap.mjs [--verbose] [dir]
// Node 18+, no dependencies. Same behavior and output as check-memory-cap.sh.
//
// Cap: the repo-root MEMORY.md uses ROOT_CAP, every other MEMORY.md uses
// NESTED_CAP, unless its first line is <!-- memory-cap: N -->.
// Words are counted as `wc -w` counts them: runs of non-whitespace.
// Prints one line per file over its cap and exits 1; otherwise prints
// nothing and exits 0. --verbose prints one line per file checked.

const ROOT_CAP = 5000;
const NESTED_CAP = 6000;

import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

const MARKER = /^<!--[ \t]*memory-cap:[ \t]*([0-9]+)[ \t]*-->[ \t]*$/;
const SKIP_DIRS = new Set(['.git', 'node_modules', 'memory-archive']);

function usage(message) {
  process.stderr.write(`${message}\nusage: check-memory-cap.mjs [--verbose] [dir]\n`);
  process.exit(2);
}

let verbose = false;
let start = '.';
let startSet = false;
for (const arg of process.argv.slice(2)) {
  if (arg === '--verbose') {
    verbose = true;
  } else if (arg.startsWith('-')) {
    usage(`unknown option: ${arg}`);
  } else if (startSet) {
    usage(`too many arguments: ${arg}`);
  } else {
    start = arg;
    startSet = true;
  }
}
if (!fs.existsSync(start) || !fs.statSync(start).isDirectory()) {
  usage(`not a directory: ${start}`);
}

// The default sort order (UTF-16 code units), written out for the linters.
function byCodeUnit(a, b) {
  if (a < b) {
    return -1;
  }
  return a > b ? 1 : 0;
}

function gitRoot(dir) {
  try {
    return execFileSync('git', ['-C', dir, 'rev-parse', '--show-toplevel'], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim();
  } catch {
    return null;
  }
}

function hasArchivePart(rel) {
  return rel.split('/').includes('memory-archive');
}

function listFromGit(root) {
  const out = execFileSync('git', ['-C', root, 'ls-files', '-z', '-co', '--exclude-standard'], {
    encoding: 'utf8',
    maxBuffer: 1024 * 1024 * 256,
  });
  // git lists a path with merge conflicts once per stage.
  const seen = new Set();
  const files = [];
  for (const rel of out.split('\0')) {
    if (!rel || seen.has(rel)) {
      continue;
    }
    seen.add(rel);
    if (path.posix.basename(rel) !== 'MEMORY.md' || hasArchivePart(rel)) {
      continue;
    }
    // A tracked file deleted from the work tree is still listed by git.
    if (!fs.existsSync(path.join(root, rel))) {
      continue;
    }
    files.push(rel);
  }
  return files.sort(byCodeUnit);
}

function listFromWalk(root) {
  const files = [];
  const walk = (rel) => {
    const abs = rel ? path.join(root, rel) : root;
    for (const entry of fs.readdirSync(abs, { withFileTypes: true })) {
      const childRel = rel ? `${rel}/${entry.name}` : entry.name;
      if (entry.isDirectory()) {
        if (!SKIP_DIRS.has(entry.name)) {
          walk(childRel);
        }
      } else if (entry.isFile() && entry.name === 'MEMORY.md') {
        files.push(childRel);
      }
    }
  };
  walk('');
  return files.sort(byCodeUnit);
}

function countWords(text) {
  const runs = text.match(/[^ \t\n\v\f\r]+/g);
  return runs ? runs.length : 0;
}

function capFor(rel, text) {
  const firstLine = text.split('\n', 1)[0].replace(/\r$/, '');
  const match = MARKER.exec(firstLine);
  if (match) {
    return Number(match[1]);
  }
  return rel === 'MEMORY.md' ? ROOT_CAP : NESTED_CAP;
}

const root = gitRoot(start);
const base = root ?? path.resolve(start);
const files = root ? listFromGit(root) : listFromWalk(base);

let over = 0;
for (const rel of files) {
  const text = fs.readFileSync(path.join(base, rel), 'latin1');
  const words = countWords(text);
  const cap = capFor(rel, text);
  if (words > cap) {
    over += 1;
    const dir = path.posix.dirname(rel);
    process.stdout.write(
      `${rel}: ${words} words, cap ${cap}. Sweep the oldest whole entries into ${dir}/memory-archive/YYYY-MM.md (see the Memory section of the repo instructions).\n`,
    );
  } else if (verbose) {
    process.stdout.write(`${rel}: ${words} words, cap ${cap}. OK.\n`);
  }
}
process.exit(over > 0 ? 1 : 0);
