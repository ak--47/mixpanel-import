// @ts-nocheck
/* eslint-disable no-undef */

/*
destinationOnly sends nothing to Mixpanel, so it needs no credential, and each record it writes
is a success. It used to throw "No valid authentication method found" for events (the flag was
assigned after resolveProjInfo ran), and it reported success: 0 however many records it wrote.
Local files only; no network.
*/

const fs = require("fs");
const os = require("os");
const path = require("path");
const mp = require("../index.js");

const LINES = [
	{ event: "a", properties: { distinct_id: "u1", time: 1682697615000, $insert_id: "a1" } },
	{ event: "b", properties: { distinct_id: "u2", time: 1682697615000, $insert_id: "b1" } },
	{ event: "c", properties: { distinct_id: "u3", time: 1682697615000, $insert_id: "c1" } },
];

let dir, input;
beforeAll(() => {
	dir = fs.mkdtempSync(path.join(os.tmpdir(), "dest-only-"));
	input = path.join(dir, "in.ndjson");
	fs.writeFileSync(input, LINES.map((l) => JSON.stringify(l)).join("\n") + "\n");
});

const opts = { recordType: "event", destinationOnly: true, verbose: false, showProgress: false };

describe.each([false, true])("destinationOnly events (fastMode: %s)", (fastMode) => {
	test.each([
		["empty strings", { project: "", token: "", secret: "" }],
		["empty object", {}],
	])("writes the file without a credential (%s) and counts each write as success", async (_name, creds) => {
		const destination = path.join(dir, `out-${fastMode}-${Object.keys(creds).length}.ndjson`);
		const result = await mp(creds, input, { ...opts, fastMode, destination });
		const written = fs.readFileSync(destination, "utf8").trim().split("\n");
		expect(written).toHaveLength(3);
		expect(result.success).toBe(3);
		expect(result.failed).toBe(0);
	});
});

test("destinationOnly without a destination is still an error", async () => {
	await expect(mp({}, input, { ...opts })).rejects.toThrow(/destination/);
});

test("an event import without destinationOnly still requires a credential", async () => {
	await expect(mp({ project: "", token: "", secret: "" }, input, { recordType: "event", verbose: false, showProgress: false }))
		.rejects.toThrow(/authentication/);
});
