#!/usr/bin/env bash
# block-ai-attribution: a PreToolUse hook. It blocks git commit, tag and merge commands, and gh pr, issue, release
# and api commands, whose text carries AI attribution: a Co-Authored-By (or Assisted-By, Generated-By) trailer for an
# AI tool, a "Generated with Claude Code" style line, a claude.com/claude-code link, or the robot emoji. It also reads
# the message file a command names (-F, --file, --body-file, --template).
#
# Source of truth: ak-repo-setup/templates/hooks/block-ai-attribution.sh. scripts/guardrails.sh copies it into
# <repo>/.claude/hooks/. Edit it there, not in a repo. templates/hooks/README.md has the portable hook rules:
#   - It reads both payload shapes: tool_input.command (Claude) and toolArgs.command (Copilot; toolArgs can be text).
#   - A tool call with no command passes, because VS Code ignores the settings "matcher".
#   - Exit 2 denies. Claude shows stderr to the model; Copilot reads the deny reason from stdout JSON.
#   - With no node it checks the raw payload text. A commit it cannot fully check is exit 1 (shown), with the fix.
# Known limits: tools other than a shell command (a GitHub MCP tool) are not checked; a message file is found from
# the payload cwd and one leading "cd <dir> &&" only.
set -uo pipefail

input="$(cat)"

trigger='(git[^|;&]*[[:space:]](commit|tag|merge)|gh[[:space:]]+(pr|issue|release|api)[[:space:]])'
trailer_tools='Claude|Anthropic|noreply@anthropic\.com|Copilot|Codex|ChatGPT|OpenAI|Gemini|Cursor Agent|cursoragent|aider|devin-ai-integration'
line_tools='Claude|Copilot|Codex|ChatGPT|Gemini|Cursor|aider|Devin|AI'
# A trailer anywhere; a "Generated with ..." phrase only where a line, a quoted message, or an escaped line starts.
pattern="(Co-Authored|Assisted|Generated|Created|Written)-By:.*($trailer_tools)"
pattern="$pattern|(^|[\"']|\\\\n)[^[:alnum:]]*(Generated|Created|Written|Shipped|Made|Built) (with|by|via|using) \\[?($line_tools)([^[:alnum:]]|$)"
pattern="$pattern|claude\\.(com|ai)/(claude-)?code|🤖"
reason="Blocked: remove the AI attribution (a Co-Authored-By trailer for an AI tool, a 'Generated with ...' line, a claude.com/claude-code link, or the robot emoji) from this commit or PR text, then run the command again. A skill or template does not override this."

deny() {
	echo "$reason" >&2
	if [ "$1" = copilot ]; then
		printf '{"permissionDecision":"deny","permissionDecisionReason":"%s"}' "$reason"
	fi
	exit 2
}

if ! command -v node >/dev/null 2>&1; then
	printf '%s' "$input" | grep -qE "$trigger" || exit 0
	shape=claude
	printf '%s' "$input" | grep -q '"toolName"' && shape=copilot
	printf '%s' "$input" | grep -qiE "$pattern" && deny "$shape"
	echo "block-ai-attribution: node is not installed, so this hook cannot read message files. Install Node 18 or later." >&2
	exit 1
fi

# Prints the shape ("copilot" or "claude"), the payload cwd, then the command text.
parsed="$(printf '%s' "$input" | node -e '
let s = "";
process.stdin.on("data", (d) => (s += d)).on("end", () => {
	let input;
	try { input = JSON.parse(s); } catch { return; }
	let args = input.tool_input ?? input.toolArgs ?? {};
	if (typeof args === "string") { try { args = JSON.parse(args); } catch { return; } }
	const cmd = args && typeof args.command === "string" ? args.command : "";
	if (!cmd) return;
	const cwd = typeof input.cwd === "string" ? input.cwd : process.cwd();
	process.stdout.write(`${"toolName" in input ? "copilot" : "claude"}\n${cwd}\n${cmd}`);
});
')"
[ -n "$parsed" ] || exit 0
shape="${parsed%%$'\n'*}"
rest="${parsed#*$'\n'}"
cwd="${rest%%$'\n'*}"
cmd="${rest#*$'\n'}"

printf '%s' "$cmd" | grep -qE "$trigger" || exit 0

# Message files resolve against the payload cwd, moved by one leading "cd <dir> &&".
base="$cwd"
lead="$(printf '%s' "$cmd" | sed -nE '1s/^[[:space:]]*cd[[:space:]]+([^&;|[:space:]]+)[[:space:]]*&&.*/\1/p' | tr -d "\"'")"
if [ -n "$lead" ]; then
	case "$lead" in /*) base="$lead" ;; *) base="$base/$lead" ;; esac
fi

text="$cmd"
while IFS= read -r f; do
	[ -n "$f" ] || continue
	case "$f" in /*) ;; *) [ -f "$f" ] || f="$base/$f" ;; esac
	[ -f "$f" ] && text="$text"$'\n'"$(cat "$f")"
done < <(printf '%s' "$cmd" | grep -oE '(--body-file|--file|--template|-F|-t)[= ]+[^ ]+' | sed -E 's/^(--body-file|--file|--template|-F|-t)[= ]+//' | tr -d "\"'")

if printf '%s' "$text" | grep -qiE "$pattern"; then
	deny "$shape"
fi
exit 0
