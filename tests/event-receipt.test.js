// @ts-nocheck
/* eslint-disable no-undef */

/*
Event / SCD receipts must account for every record in every batch.

/import reports a batch through `num_records_imported` and `failed_records`. A response that
rejects the WHOLE batch carries neither (401 for a bad or wrong-region token, 5xx or a network
error after retries, a body that is not JSON). Both transports counted only those two fields, so
such a batch added 0 to success and 0 to failed and the import read as clean. DM4 production,
2026-12-07: 1,414,007 events sent, `success: 0, failed: 0`.

Runs against LOCAL http servers on both transports, with a real JobConfig so job.store() and
job.errors behave as in production. No network egress.
*/

const http = require("http");
const { flushToMixpanel, flushToMixpanelWithUndici, destroy } = require("../components/importers.js");
const Job = require("../components/job.js");

jest.setTimeout(30000);

function startServer(handler) {
	return new Promise((resolve) => {
		const connections = [];
		let hits = 0;
		const server = http.createServer((req, res) => {
			let body = "";
			req.on("data", (c) => { body += c; });
			req.on("end", () => handler(req, res, JSON.parse(body), hits++));
		});
		server.on("connection", (s) => connections.push(s));
		server.listen(0, "127.0.0.1", () => {
			resolve({
				origin: `http://127.0.0.1:${server.address().port}`,
				hits: () => hits,
				close: () => new Promise((r) => {
					for (const s of connections) s.destroy();
					server.close(() => r());
				})
			});
		});
	});
}

function json(res, code, body) {
	res.writeHead(code, { "Content-Type": "application/json" });
	res.end(JSON.stringify(body));
}

function makeJob(origin, opts = {}) {
	const job = new Job({ token: "0123456789abcdef0123456789abcdef" }, {
		recordType: "event", compress: false, maxRetries: 0, abridged: false, verbose: false, showProgress: false, ...opts
	});
	// url is a getter on JobConfig (region + recordType); pin it to the local server
	Object.defineProperty(job, "url", { value: `${origin}/import` });
	return job;
}

function batchOf(size, offset = 0) {
	return Array.from({ length: size }, (_, i) => ({
		event: "probe", properties: { distinct_id: `u${offset + i}`, time: 1700000000000, $insert_id: `p-${offset + i}` }
	}));
}

const UNAUTHORIZED = "Unauthorized, invalid project secret. See docs for more information: https://developer.mixpanel.com/reference/authentication#project-secret";

describe.each([
	["undici", flushToMixpanelWithUndici],
	["got", flushToMixpanel],
])("event receipts account for the whole batch (%s)", (transport, flush) => {
	let srv;
	afterEach(async () => {
		await destroy();
		if (srv) await srv.close();
		srv = null;
	});

	test("whole-batch auth failure: 401 counts every record as failed, and names the cause once", async () => {
		srv = await startServer((req, res) => json(res, 401, { error: UNAUTHORIZED, status: 0 }));
		const job = makeJob(srv.origin, { transport });
		await flush(batchOf(3), job);
		expect(job.success).toBe(0);
		expect(job.failed).toBe(3);
		expect(job.errors).toEqual({ [UNAUTHORIZED]: 1 });
	});

	test("abridged: 401 still counts every record as failed", async () => {
		srv = await startServer((req, res) => json(res, 401, { error: UNAUTHORIZED, status: 0 }));
		const job = makeJob(srv.origin, { transport, abridged: true });
		await flush(batchOf(3), job);
		expect(job.success + job.failed).toBe(3);
		expect(job.failed).toBe(3);
		expect(job.errors[UNAUTHORIZED]).toBe(1);
	});

	test("retries run out: 503 every time counts the batch as failed", async () => {
		srv = await startServer((req, res) => json(res, 503, { error: "unavailable", status: 0 }));
		const job = makeJob(srv.origin, { transport, maxRetries: 1 });
		await flush(batchOf(5), job);
		expect(srv.hits()).toBe(2);
		expect(job.success).toBe(0);
		expect(job.failed).toBe(5);
	});

	test("body is not JSON: 502 with HTML counts the batch as failed", async () => {
		srv = await startServer((req, res) => {
			res.writeHead(502, { "Content-Type": "text/html" });
			res.end("<html><body>Bad Gateway</body></html>");
		});
		const job = makeJob(srv.origin, { transport, maxRetries: 0 });
		await flush(batchOf(4), job);
		expect(job.success).toBe(0);
		expect(job.failed).toBe(4);
		expect(Object.keys(job.errors).length).toBe(1);
	});

	test("strict partial: 400 with failed_records counts each record once", async () => {
		srv = await startServer((req, res, body) => json(res, 400, {
			code: 400, status: "Bad Request", error: "some data points in the request failed validation",
			num_records_imported: body.length - 2,
			failed_records: [{ index: 0, message: "bad time" }, { index: 1, message: "bad time" }]
		}));
		const job = makeJob(srv.origin, { transport });
		await flush(batchOf(2000), job);
		expect(job.success).toBe(1998);
		expect(job.failed).toBe(2);
	});

	test("non-strict short count: 200 below the batch length counts the gap as failed", async () => {
		srv = await startServer((req, res, body) => json(res, 200, { code: 200, status: "OK", num_records_imported: body.length - 7 }));
		const job = makeJob(srv.origin, { transport, strict: false });
		await flush(batchOf(100), job);
		expect(job.success).toBe(93);
		expect(job.failed).toBe(7);
		expect(job.errors).toEqual({ "7 records not confirmed by /import (HTTP 200)": 1 });
	});

	test("concurrency: alternating 200 / 401 over 8 workers, success + failed === total sent", async () => {
		srv = await startServer((req, res, body, hit) => (hit % 2
			? json(res, 401, { error: UNAUTHORIZED, status: 0 })
			: json(res, 200, { code: 200, status: "OK", num_records_imported: body.length })));
		const job = makeJob(srv.origin, { transport, workers: 8 });
		const sizes = [2000, 1500, 2000, 999, 1];
		const batches = sizes.map((n, i) => batchOf(n, i * 2000));
		for (const b of batches) job.addBatchLength(b.length);
		await Promise.all(batches.map((b) => flush(b, job)));
		const total = sizes.reduce((a, b) => a + b, 0);
		expect(job.success + job.failed).toBe(total);
		expect(job.failed).toBeGreaterThan(0);
		expect(job.success).toBeGreaterThan(0);
	});

	test("healthy: 200 with the full count leaves failed 0 and errors empty", async () => {
		srv = await startServer((req, res, body) => json(res, 200, { code: 200, status: "OK", num_records_imported: body.length }));
		const job = makeJob(srv.origin, { transport });
		await flush(batchOf(2000), job);
		expect(job.success).toBe(2000);
		expect(job.failed).toBe(0);
		expect(job.errors).toEqual({});
	});

	test("scd uses the same rule", async () => {
		srv = await startServer((req, res) => json(res, 401, { error: UNAUTHORIZED, status: 0 }));
		const job = makeJob(srv.origin, { transport, recordType: "scd" });
		await flush(batchOf(6), job);
		expect(job.failed).toBe(6);
	});
});
