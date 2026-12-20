// stream-json >= 3 is ESM-only. Node >= 20.19 can require() it, but loading it at module
// scope would make every CJS consumer of mixpanel-import load ESM, which breaks test runners
// such as Jest without --experimental-vm-modules. Load it only when a JSON array is parsed.

/** @type {any} */
let streamArray;

/**
 * Duplex: bytes of one top-level JSON array in, `{ key, value }` objects out (one per element).
 * @param {object} [options] Node stream options (e.g. highWaterMark)
 * @returns {import('stream').Duplex}
 */
function jsonArrayParser(options = {}) {
	if (!streamArray) {
		// @ts-ignore stream-json 3 types need moduleResolution node16+; tsconfig uses classic node resolution
		const mod = require('stream-json/streamers/stream-array.js');
		streamArray = mod.default || mod;
	}
	return streamArray.withParserAsStream(options);
}

module.exports = { jsonArrayParser };
