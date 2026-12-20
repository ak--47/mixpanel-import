// @ts-nocheck
/* eslint-disable no-undef */
/* A failed auth setup must not print credential values (it used to dump the whole JobConfig). */
const Job = require('../components/job.js');

const VALUES = {
	pass: 'PASS-VALUE-xyz',
	secondToken: 'SECOND-TOKEN-VALUE-xyz',
	s3Key: 'S3-KEY-VALUE-xyz',
	s3Secret: 'S3-SECRET-VALUE-xyz',
	gcsCredentials: '/path/to/KEYFILE-VALUE-xyz.json'
};

function captureConstructError(opts) {
	const lines = [];
	const spy = jest.spyOn(console, 'error').mockImplementation((...args) => {
		lines.push(args.map(a => (typeof a === 'string' ? a : JSON.stringify(a))).join(' '));
	});
	let error;
	try {
		new Job({ ...VALUES }, { verbose: false, showProgress: false, ...opts });
	} catch (e) {
		error = e;
	} finally {
		spy.mockRestore();
	}
	return { error, printed: lines.join('\n') };
}

describe('auth failure output', () => {
	test.each(['event', 'export'])('%s: names the credential fields, prints no values', recordType => {
		const { error, printed } = captureConstructError({ recordType });
		expect(error).toBeInstanceOf(Error);
		expect(printed).toContain('credentialsProvided');
		expect(printed).toContain('pass');
		expect(printed).toContain('secondToken');
		for (const value of Object.values(VALUES)) expect(printed).not.toContain(value);
	});
});
