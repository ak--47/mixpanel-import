// @ts-nocheck
/* eslint-disable no-undef */
/* Local-only tests for the JSON parsing paths that moved off stream-json 1.x:
 * - components/json-array.js (stream-json 3.x StreamArray, loaded lazily)
 * - components/jsonl.js (JsonlParser on a local Utf8Stream base class)
 * - parsers.itemStream for strict_json and jsonl, single file and folder
 */
const fs = require('fs');
const os = require('os');
const path = require('path');
const { Readable } = require('stream');
const { execFileSync } = require('child_process');

const { jsonArrayParser } = require('../components/json-array.js');
const JsonlParser = require('../components/jsonl.js');
const { itemStream } = require('../components/parsers.js');

const ROOT = path.resolve(__dirname, '..');

/** Split a string into Buffer chunks of `size` bytes, so multi-byte characters straddle chunk edges. */
function byteChunks(str, size) {
	const buf = Buffer.from(str, 'utf8');
	const out = [];
	for (let i = 0; i < buf.length; i += size) out.push(buf.subarray(i, i + size));
	return out;
}

function collect(stream) {
	return new Promise((resolve, reject) => {
		const out = [];
		stream.on('data', d => out.push(d));
		stream.on('end', () => resolve(out));
		stream.on('error', reject);
	});
}

let tmpDir;
beforeAll(() => {
	tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mp-json-parsing-'));
});
afterAll(() => {
	fs.rmSync(tmpDir, { recursive: true, force: true });
});

describe('jsonArrayParser (stream-json 3.x)', () => {
	test('parses a top-level array into { key, value } items across byte-split chunks', async () => {
		const records = [
			{ event: 'a', properties: { distinct_id: 'ü-1', nested: { arr: [1, 2, { x: null }] } } },
			{ event: 'b 日本語 🚀', properties: { n: -1.5e3, t: true } },
			42,
			'plain string',
			[1, [2, [3]]]
		];
		const items = await collect(Readable.from(byteChunks(JSON.stringify(records), 3)).pipe(jsonArrayParser()));
		expect(items.map(i => i.key)).toEqual([0, 1, 2, 3, 4]);
		expect(items.map(i => i.value)).toEqual(records);
	});

	test('a "__proto__" key stays an own property and pollutes nothing', async () => {
		const input = '[{"event":"x","__proto__":{"polluted":true},"properties":{"__proto__":{"polluted":true}}}]';
		const [item] = await collect(Readable.from([input]).pipe(jsonArrayParser()));
		const rec = item.value;
		expect(Object.getPrototypeOf(rec)).toBe(Object.prototype);
		expect(Object.getPrototypeOf(rec.properties)).toBe(Object.prototype);
		expect(Object.prototype.hasOwnProperty.call(rec, '__proto__')).toBe(true);
		expect(rec.polluted).toBeUndefined();
		expect(({}).polluted).toBeUndefined();
	});

	test('rejects a top-level value that is not an array', async () => {
		await expect(collect(Readable.from(['{"event":"x"}']).pipe(jsonArrayParser()))).rejects.toThrow();
	});

	test('rejects malformed JSON', async () => {
		await expect(collect(Readable.from(['[{"event":"x"},{"event":]']).pipe(jsonArrayParser()))).rejects.toThrow();
	});

	test('handles an empty array', async () => {
		expect(await collect(Readable.from(['[ ]']).pipe(jsonArrayParser()))).toEqual([]);
	});
});

describe('JsonlParser (local Utf8Stream base)', () => {
	const lines = [
		{ event: 'one', properties: { s: 'naïve café' } },
		{ event: 'two', properties: { s: '日本語 🚀' } },
		{ event: 'three', properties: {} }
	];
	const text = lines.map(l => JSON.stringify(l)).join('\n');

	test('parses lines split mid-line and mid-character; last line needs no newline', async () => {
		const items = await collect(Readable.from(byteChunks(text, 5)).pipe(JsonlParser.parser()));
		expect(items.map(i => i.key)).toEqual([0, 1, 2]);
		expect(items.map(i => i.value)).toEqual(lines);
	});

	test('accepts string chunks and skips blank lines', async () => {
		const items = await collect(Readable.from(['\n', text.slice(0, 7), text.slice(7) + '\n\n']).pipe(JsonlParser.parser()));
		expect(items.map(i => i.value)).toEqual(lines);
	});

	test('errorIndicator: bad lines go to the handler and are dropped when it returns undefined', async () => {
		const bad = [];
		const input = `${JSON.stringify(lines[0])}\n{not json\n${JSON.stringify(lines[1])}`;
		const parser = JsonlParser.parser({ errorIndicator: (_err, raw) => { bad.push(raw); return undefined; } });
		const items = await collect(Readable.from([input]).pipe(parser));
		expect(items.map(i => i.value)).toEqual([lines[0], lines[1]]);
		expect(bad).toEqual(['{not json']);
	});

	test('checkErrors: a bad line emits an error', async () => {
		const parser = JsonlParser.parser({ checkErrors: true });
		await expect(collect(Readable.from(['{"a":1}\n{bad\n']).pipe(parser))).rejects.toThrow();
	});

	test('a "__proto__" key stays an own property', async () => {
		const [item] = await collect(Readable.from(['{"__proto__":{"polluted":true}}\n']).pipe(JsonlParser.parser()));
		expect(Object.getPrototypeOf(item.value)).toBe(Object.prototype);
		expect(({}).polluted).toBeUndefined();
	});
});

describe('itemStream', () => {
	const job = { highWater: 16, parseErrorHandler: undefined };
	const a = [{ event: 'a1' }, { event: 'a2' }];
	const b = [{ event: 'b1' }];

	test('strict_json: single file', async () => {
		const file = path.join(tmpDir, 'one.json');
		fs.writeFileSync(file, JSON.stringify(a));
		expect(await collect(itemStream(file, 'strict_json', job))).toEqual(a);
	});

	test('strict_json: several files', async () => {
		const f1 = path.join(tmpDir, 'multi-1.json');
		const f2 = path.join(tmpDir, 'multi-2.json');
		fs.writeFileSync(f1, JSON.stringify(a));
		fs.writeFileSync(f2, JSON.stringify(b));
		expect(await collect(itemStream([f1, f2], 'strict_json', job))).toEqual([...a, ...b]);
	});

	test('strict_json: gzipped file', async () => {
		const file = path.join(tmpDir, 'one.json.gz');
		fs.writeFileSync(file, require('zlib').gzipSync(JSON.stringify(a)));
		expect(await collect(itemStream(file, 'strict_json', job, true))).toEqual(a);
	});

	test('jsonl: several files without trailing newlines', async () => {
		const f1 = path.join(tmpDir, 'multi-1.jsonl');
		const f2 = path.join(tmpDir, 'multi-2.jsonl');
		fs.writeFileSync(f1, a.map(r => JSON.stringify(r)).join('\n'));
		fs.writeFileSync(f2, b.map(r => JSON.stringify(r)).join('\n'));
		expect(await collect(itemStream([f1, f2], 'jsonl', job))).toEqual([...a, ...b]);
	});
});

describe('stream-json is not loaded at require time', () => {
	// With require(esm) turned off, any eager require of ESM-only stream-json would throw.
	test('index.js loads with --no-experimental-require-module', () => {
		const out = execFileSync(process.execPath, ['--no-experimental-require-module', '-e', 'require("./index.js"); console.log("ok")'], {
			cwd: ROOT,
			encoding: 'utf8',
			timeout: 30000
		});
		expect(out.trim().split('\n').pop()).toBe('ok');
	});
});
