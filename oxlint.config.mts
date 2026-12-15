import cloudflare from '@cloudflare/oxlint-config';
import { defineConfig } from 'oxlint';

// Added by sync_hooks --setup (ak-scripts) on 2026-12-14. Rules marked "baseline" had findings when
// oxlint arrived, so they run as warnings and the edit hook flags only new problems. A lint pass fixes a
// rule's findings and deletes its line, or turns the rule off with the reason beside it.
export default defineConfig({
	extends: [cloudflare],
	env: cloudflare.env,
	// baseline: oxlint cannot parse these files, so it skips them. Fix each one, then delete it from ignorePatterns.
	//   index.d.ts: TS(2499) An interface can only extend an identifier/qualified-name with optional type arguments.
	ignorePatterns: [...cloudflare.ignorePatterns, 'dist/**', 'build/**', 'coverage/**', 'tmp/**', '**/*.min.js', 'index.d.ts'],
	// baseline: 11 unused eslint-disable comments at setup, so they warn. Delete them, then delete this setting.
	// baseline: type-aware rules start off. tsgolint rejects the repo's config: tsconfig.json: Invalid tsconfig. Option 'moduleResolution=node10' has been removed. Please remove it from your configuration. See https://github.com/oxc-project/tsgolint/issues/351 for more information.
	// Fix that config, then set typeAware: true, typeCheck: true.
	options: { typeAware: false, reportUnusedDisableDirectives: 'warn' },
	rules: {
		'curly': 'warn', // baseline: 804 findings
		'typescript/no-require-imports': 'warn', // baseline: 326 findings
		'no-console': 'warn', // baseline: 224 findings
		'unicorn/numeric-separators-style': 'warn', // baseline: 170 findings
		'unicorn/prefer-node-protocol': 'warn', // baseline: 118 findings
		'unicorn/catch-error-name': 'warn', // baseline: 104 findings
		'no-unused-vars': 'warn', // baseline: 77 findings
		'object-shorthand': 'warn', // baseline: 50 findings
		'unicorn/prefer-string-replace-all': 'warn', // baseline: 48 findings
		'unicorn/prefer-optional-catch-binding': 'warn', // baseline: 47 findings
		'unicorn/consistent-function-scoping': 'warn', // baseline: 38 findings
		'unicorn/prefer-number-properties': 'warn', // baseline: 31 findings
		'prefer-const': 'warn', // baseline: 21 findings
		'unicorn/prefer-string-slice': 'warn', // baseline: 20 findings
		'no-undef': 'warn', // baseline: 19 findings
		'no-useless-escape': 'warn', // baseline: 18 findings
		'no-promise-executor-return': 'warn', // baseline: 17 findings
		'unicorn/prefer-native-coercion-functions': 'warn', // baseline: 17 findings
		'unicorn/prefer-dom-node-append': 'warn', // baseline: 14 findings
		'eqeqeq': 'warn', // baseline: 13 findings
		'no-unused-expressions': 'warn', // baseline: 12 findings
		'preserve-caught-error': 'warn', // baseline: 12 findings
		'unicorn/text-encoding-identifier-case': 'warn', // baseline: 12 findings
		'typescript/no-explicit-any': 'warn', // baseline: 10 findings
		'unicorn/no-hex-escape': 'warn', // baseline: 9 findings
		'unicorn/prefer-string-raw': 'warn', // baseline: 9 findings
		'no-useless-assignment': 'warn', // baseline: 7 findings
		'no-var': 'warn', // baseline: 7 findings
		'quality/no-conditional-empty-object-spread': 'warn', // baseline: 6 findings
		'unicorn/prefer-set-has': 'warn', // baseline: 6 findings
		'@nkzw/no-instanceof': 'warn', // baseline: 5 findings
		'unicorn/prefer-at': 'warn', // baseline: 5 findings
		'no-eval': 'warn', // baseline: 4 findings
		'unicorn/prefer-top-level-await': 'warn', // baseline: 4 findings
		'no-throw-literal': 'warn', // baseline: 3 findings
		'typescript/use-unknown-in-catch-callback-variable': 'warn', // baseline: 3 findings
		'unicorn/prefer-structured-clone': 'warn', // baseline: 3 findings
		'no-debugger': 'warn', // baseline: 2 findings
		'no-prototype-builtins': 'warn', // baseline: 2 findings
		'prefer-arrow-callback': 'warn', // baseline: 2 findings
		'prefer-object-has-own': 'warn', // baseline: 2 findings
		'quality/no-array-filter-map': 'warn', // baseline: 2 findings
		'unicorn/no-useless-spread': 'warn', // baseline: 2 findings
		'unicorn/prefer-array-flat-map': 'warn', // baseline: 2 findings
		'unicorn/prefer-single-call': 'warn', // baseline: 2 findings
		'oxc/number-arg-out-of-range': 'warn', // baseline: 1 findings
		'quality/no-reduce-accumulator-copy': 'warn', // baseline: 1 findings
		'typescript/array-type': 'warn', // baseline: 1 findings
		'typescript/return-await': 'warn', // baseline: 1 findings
		'typescript/unbound-method': 'warn', // baseline: 1 findings
		'unicorn/no-array-fill-with-reference-type': 'warn', // baseline: 1 findings
		'unicorn/no-typeof-undefined': 'warn', // baseline: 1 findings
	},
});
