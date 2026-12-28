#!/usr/bin/env bash
# oxlint-on-edit: a PostToolUse hook. It lints each JS or TS file an agent just wrote, with the repo's oxlint
# config. On an error it prints the findings to stderr and exits 2, so the agent sees them and fixes the cause.
#
# Source of truth: ak-repo-setup/templates/hooks/oxlint-on-edit.sh. scripts/guardrails.sh copies it into
# <repo>/.claude/hooks/. Edit it there, not in a repo. templates/hooks/README.md has the portable hook rules it follows:
#   - It finds the repo from its own path. Only Claude Code sets $CLAUDE_PROJECT_DIR.
#   - It picks the edit tools itself, because VS Code ignores the settings "matcher".
#   - It reads both payload shapes: tool_name + tool_input (Claude, snake_case) and toolName + toolArgs (Copilot).
#   - It resolves symlinks and passes repo-relative paths, so oxlint applies the root config.
#   - stdout stays empty. A missing oxlint is exit 1 (shown, not blocking), with the fix.
set -euo pipefail

root="$(cd -P "$(dirname "$0")/../.." && pwd)"
input="$(cat)"

files="$(printf '%s' "$input" | ROOT="$root" node -e '
const fs = require("fs");
const path = require("path");
let s = "";
process.stdin.on("data", (d) => (s += d)).on("end", () => {
	let input;
	try { input = JSON.parse(s); } catch { return; }
	const name = String(input.tool_name ?? input.toolName ?? "");
	// Edit tools: Claude Edit, Write, MultiEdit, NotebookEdit; VS Code create_file, replace_string_in_file,
	// multi_replace_string_in_file, insert_edit_into_file, edit_notebook_file, apply_patch; Copilot edit, create.
	if (!/(edit|write|create|replace|insert|patch)/i.test(name) || /(read|view|search|list|get_)/i.test(name)) return;
	let args = input.tool_input ?? input.toolArgs ?? {};
	if (typeof args === "string") { try { args = JSON.parse(args); } catch { return; } }
	const many = (list, key) => (Array.isArray(list) ? list.map((x) => x?.[key]) : []);
	const paths = [args.file_path, args.filePath, args.path, args.notebook_path,
		...many(args.replacements, "filePath"), ...many(args.edits, "file_path"), ...many(args.files, "filePath")];
	const root = fs.realpathSync(process.env.ROOT);
	const base = typeof input.cwd === "string" ? input.cwd : root;
	const out = new Set();
	for (const p of paths) {
		if (typeof p !== "string" || !/\.(js|mjs|cjs|ts|mts|cts|jsx|tsx)$/.test(p)) continue;
		let real;
		try { real = fs.realpathSync(path.resolve(base, p)); } catch { continue; }
		const rel = path.relative(root, real);
		if (rel && !rel.startsWith("..") && !path.isAbsolute(rel)) out.add(rel);
	}
	process.stdout.write([...out].join("\n"));
});
')"

[ -n "$files" ] || exit 0

cd "$root"
if [ ! -x node_modules/.bin/oxlint ]; then
	echo "oxlint-on-edit: oxlint is not installed in $root. Run: npm ci" >&2
	exit 1
fi

args=()
while IFS= read -r f; do args+=("$f"); done <<<"$files"
if ! output="$(node_modules/.bin/oxlint --no-error-on-unmatched-pattern -- "${args[@]}" 2>&1)"; then
	printf 'oxlint found problems in %s:\n%s\n' "${args[*]}" "$output" >&2
	exit 2
fi
exit 0
