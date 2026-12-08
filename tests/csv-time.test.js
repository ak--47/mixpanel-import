// @ts-nocheck
/* eslint-disable no-undef */

/*
Every CSV reader passes rows through flat, and an epoch `time` string survives as an epoch.

The readers used to disagree. Local streamed CSV left rows flat; local in-memory, GCS and S3
nested them into {event, properties} and ran dayjs.utc(time), which reads "1682697615" as a date
pattern: -8903034000000, the year 1687. Now no reader shapes a row; fixData does, and it turns an
epoch string into a number.

GCS and S3 readers need live buckets, so they are not covered here (cloud.test.js reads them).
*/

const fs = require("fs");
const os = require("os");
const path = require("path");
const mp = require("../index.js");
const { ezTransforms, fixTime } = require("../components/transforms.js");

const CSV = [
	"event,distinct_id,time,colorTheme",
	"button_click,u1,1682697615,red",
	"button_click,u2,1682697615000,blue",
	"button_click,u3,2023-04-28T16:00:15Z,green",
].join("\n");

let file;
beforeAll(() => {
	file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "csv-time-")), "sample.csv");
	fs.writeFileSync(file, CSV);
});

const base = { recordType: "event", streamFormat: "csv", dryRun: true, verbose: false, showProgress: false };

describe.each([
	["streamed", { forceStream: true }],
	["in memory", { forceStream: false }],
])("local CSV reader (%s)", (_name, readerOpts) => {
	test("leaves rows flat and time untouched without fixData", async () => {
		const { dryRun } = await mp({ token: "abc" }, file, { ...base, ...readerOpts, fixData: false });
		expect(dryRun[0]).toEqual({ event: "button_click", distinct_id: "u1", time: "1682697615", colorTheme: "red" });
		expect(dryRun.map((r) => r.time)).toEqual(["1682697615", "1682697615000", "2023-04-28T16:00:15Z"]);
	});

	test("fixData turns epoch strings (s and ms) and ISO strings into epoch numbers", async () => {
		const { dryRun } = await mp({ token: "abc" }, file, { ...base, ...readerOpts, fixData: true });
		expect(dryRun.map((r) => r.properties.time)).toEqual([1682697615, 1682697615000, 1682697615000]);
	});
});

describe("time fixers on epoch strings", () => {
	const job = { recordType: "event" };
	test.each([
		["1682697615", 1682697615],
		["1682697615000", 1682697615000],
		["2023-04-28T16:00:15Z", 1682697615000],
	])("ezTransforms: %s -> %s", (time, expected) => {
		const out = ezTransforms(job)({ event: "e", properties: { distinct_id: "u", time } });
		expect(out.properties.time).toBe(expected);
	});

	test.each([
		["1682697615", 1682697615],
		["1682697615000", 1682697615000],
		["2023-04-28T16:00:15Z", 1682697615000],
	])("fixTime: %s -> %s", (time, expected) => {
		expect(fixTime()({ event: "e", properties: { time } }).properties.time).toBe(expected);
	});
});
