// @ts-nocheck
/* eslint-disable no-undef */
/* Security guards on the web UI (ui/server.js), all local:
 * - binds to loopback by default
 * - refuses cross-origin browser requests (CSRF / cross-site WebSocket hijacking)
 * - job ids from the client cannot escape tmpDir (download + delete routes)
 * - Snowcat jobType must be a plain path segment
 * - secrets are redacted before logging
 * The server runs in a child process: ui/server.js keeps timers alive at module scope.
 */
const { spawn, execFileSync } = require('child_process');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');
const WebSocket = require('ws');

const ROOT = path.resolve(__dirname, '..');
const UI_TMP = path.join(ROOT, 'tmp'); // tmpDir outside production

function freePort() {
	return new Promise((resolve, reject) => {
		const srv = net.createServer();
		srv.listen(0, '127.0.0.1', () => {
			const { port } = srv.address();
			srv.close(() => resolve(port));
		});
		srv.on('error', reject);
	});
}

let child;
let base;
let boundAddress;
let victimDir;

beforeAll(async () => {
	const port = await freePort();
	const env = { ...process.env, NODE_ENV: 'test' };
	delete env.HOST;
	delete env.K_SERVICE;
	delete env.SLACK_WEBHOOK_URL;
	child = spawn(process.execPath, ['-e', `require('./ui/server.js').startUI({ port: ${port} }).then(s => console.log('READY ' + s.address().address))`], {
		cwd: ROOT,
		env,
		stdio: ['ignore', 'pipe', 'pipe']
	});
	boundAddress = await new Promise((resolve, reject) => {
		let out = '';
		const timer = setTimeout(() => reject(new Error(`UI did not start: ${out}`)), 20000);
		child.stdout.on('data', d => {
			out += d;
			const m = out.match(/READY (\S+)/);
			if (m) {
				clearTimeout(timer);
				resolve(m[1]);
			}
		});
		child.stderr.on('data', d => { out += d; });
		child.on('exit', code => reject(new Error(`UI exited ${code}: ${out}`)));
	});
	base = `http://127.0.0.1:${port}`;

	// a directory outside tmpDir that the traversal tests aim at
	victimDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mp-ui-victim-'));
	fs.writeFileSync(path.join(victimDir, 'secret.txt'), 'do not serve');
}, 30000);

afterAll(() => {
	if (child) child.kill();
	if (victimDir) fs.rmSync(victimDir, { recursive: true, force: true });
});

/** URL path segment that walks from tmpDir to victimDir, with "/" encoded as %2F. */
function traversalId() {
	return encodeURIComponent(path.relative(UI_TMP, victimDir));
}

describe('UI server binding', () => {
	test('listens on loopback when HOST, NODE_ENV=production and K_SERVICE are unset', () => {
		expect(boundAddress).toBe('127.0.0.1');
	});
});

describe('cross-origin browser requests are refused', () => {
	test('POST with a foreign Origin gets 403', async () => {
		const res = await fetch(`${base}/sample`, { method: 'POST', headers: { Origin: 'http://evil.example' } });
		expect(res.status).toBe(403);
	});

	test('POST with Sec-Fetch-Site: cross-site gets 403', async () => {
		const res = await fetch(`${base}/job`, { method: 'POST', headers: { 'Sec-Fetch-Site': 'cross-site' } });
		expect(res.status).toBe(403);
	});

	test('POST with a malformed Origin gets 403', async () => {
		const res = await fetch(`${base}/sample`, { method: 'POST', headers: { Origin: 'not a url' } });
		expect(res.status).toBe(403);
	});

	test('same-origin and non-browser POSTs reach the route', async () => {
		const body = () => { const f = new FormData(); f.append('credentials', '{}'); f.append('options', '{}'); return f; };
		const same = await fetch(`${base}/sample`, { method: 'POST', body: body(), headers: { Origin: base, 'Sec-Fetch-Site': 'same-origin' } });
		expect(same.status).toBe(400); // route ran: "No files or cloud paths provided"
		const noHeaders = await fetch(`${base}/sample`, { method: 'POST', body: body() });
		expect(noHeaders.status).toBe(400);
	});

	test('GET is not blocked', async () => {
		const res = await fetch(`${base}/health`, { headers: { Origin: 'http://evil.example' } });
		expect(res.status).toBe(200);
	});

	test('WebSocket handshake from a foreign origin is rejected', async () => {
		const ws = new WebSocket(base.replace('http', 'ws'), { origin: 'http://evil.example' });
		const outcome = await new Promise(resolve => {
			ws.on('open', () => resolve('open'));
			ws.on('unexpected-response', (_req, res) => resolve(res.statusCode));
			ws.on('error', () => resolve('error'));
		});
		ws.terminate();
		expect(outcome).not.toBe('open');
	});

	test('WebSocket handshake without Origin (non-browser) is accepted', async () => {
		const ws = new WebSocket(base.replace('http', 'ws'));
		const outcome = await new Promise(resolve => {
			ws.on('open', () => resolve('open'));
			ws.on('error', e => resolve(e.message));
		});
		ws.terminate();
		expect(outcome).toBe('open');
	});
});

describe('job ids cannot escape tmpDir', () => {
	test('download route with a traversal id serves nothing and deletes nothing', async () => {
		const res = await fetch(`${base}/download/${traversalId()}/secret.txt`);
		expect(res.status).toBe(404);
		expect(await res.text()).not.toContain('do not serve');
		await new Promise(r => setTimeout(r, 1500)); // the route deletes 1s after a download
		expect(fs.existsSync(path.join(victimDir, 'secret.txt'))).toBe(true);
	});

	test('download route without filename and a traversal id serves nothing', async () => {
		const res = await fetch(`${base}/download/${traversalId()}`);
		expect(res.status).toBe(404);
		expect(fs.existsSync(victimDir)).toBe(true);
	});

	test('DELETE /job with a traversal id deletes nothing', async () => {
		await fetch(`${base}/job/${traversalId()}`, { method: 'DELETE' });
		expect(fs.existsSync(path.join(victimDir, 'secret.txt'))).toBe(true);
	});
});

describe('Snowcat proxy', () => {
	test('a jobType that is not a plain path segment is refused', async () => {
		for (const jobType of ['../admin', 'import/../x', 'import?x=1', 'a#b']) {
			const res = await fetch(`${base}/snowcat/request`, {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({ jobType, cloud_path: 'gs://bucket/x' })
			});
			expect(res.status).toBe(400);
			expect((await res.json()).error).toBe('Invalid jobType');
		}
	});
});

describe('redactSecrets', () => {
	test('replaces secret-looking fields at any depth and keeps the rest', () => {
		const input = {
			mp_secret: 's', mp_pass: 'p', mp_token: 't', mp_acct: 'svc.acct', cloud_path: 'gs://b/x',
			options: { start_date: '2024-01-01', second_token: 't2', s3Secret: 'k', nested: [{ bearer: 'b' }] },
			empty_token: ''
		};
		const script = `process.stdout.write(JSON.stringify(require('./ui/server.js').redactSecrets(${JSON.stringify(input)}))); process.exit(0)`;
		const out = execFileSync(process.execPath, ['-e', script], { cwd: ROOT, env: { ...process.env, NODE_ENV: 'test' }, encoding: 'utf8', timeout: 30000 });
		expect(JSON.parse(out)).toEqual({
			mp_secret: '<redacted>', mp_pass: '<redacted>', mp_token: '<redacted>', mp_acct: 'svc.acct', cloud_path: 'gs://b/x',
			options: { start_date: '2024-01-01', second_token: '<redacted>', s3Secret: '<redacted>', nested: [{ bearer: '<redacted>' }] },
			empty_token: ''
		});
	});
});
