// $ parsers
const { chunkForSize } = require("./parsers.js");
const u = require('ak-tools');

// $ native node streams
const { Transform, PassThrough, pipeline } = require('stream');
const { pipeline: pipelinePromise } = require('stream/promises');
const ParallelTransform = require('parallel-transform');

// $ garbage collection
const v8 = require('v8');

// $ networking + filesystem
const { exportEvents, exportProfiles, deleteProfiles } = require('./exporters');
const { flushLookupTable, flushToMixpanel, flushToMixpanelWithUndici } = require('./importers.js');
const { createMemoryMonitor } = require('./smart-config.js');
const { replaceAnnotations, getAnnotations, deleteAnnotations } = require('./meta.js');
const { createDestinationStream, createTeeStream } = require('./destination-writer.js');
const fs = require('fs');

// $ env
const cliParams = require('./cli.js');
const counter = cliParams.showProgress;
const { logger } = require('../components/logs.js');

// $ transforms
const { isNotEmpty } = require('./transforms.js');
const MIXPANEL_NOISE = require('./mixpanel-noise.json');

// $ utils
const dayjs = require('dayjs');
const utc = require('dayjs/plugin/utc');
dayjs.extend(utc);

/** @typedef {import('./job')} JobConfig */
/** @typedef {import('../index').Data} Data */
/** @typedef {import('../index').Options} Options */
/** @typedef {import('../index').Creds} Creds */
/** @typedef {import('../index').ImportResults} ImportResults */

/**
 * filterMixpanelNoise: apply the source's deletes on the raw record (components/deletes.js).
 * Runs right after the first existence filter, before the vendor transform, so the match sees the
 * source's name, ids and time. A drop is tallied `empty` as well, so total - empty still counts
 * what was sent. Orphan `$delete` rows are counted at flush.
 * @param {JobConfig} job
 * @returns {Transform}
 */
function createDeleteApplier(job) {
	const index = job.deleteIndex;
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(chunk, encoding, callback) {
			if (index.drop(job, chunk)) {
				job.empty++;
				return callback();
			}
			callback(null, chunk);
		},
		flush(callback) {
			index.countOrphans(job);
			callback();
		}
	});
}

/**
 * filterMixpanelNoise: drop every event whose name is a `drop_events` name ($mp_session_record: a
 * Session Replay checkpoint whose recording exists only in the source project). Runs on the raw
 * record, before the vendor and user transforms, so a later rename cannot change what is dropped.
 * Needs no prescan. Exact, case-sensitive match on a string `event`. A drop is counted as
 * `noise_removed['event:<name>']` and tallied `empty`, so total - empty still counts what was sent.
 * parity: snowcat go-worker/internal/transform/noise.go DropNoiseEvent
 * @param {JobConfig} job
 * @param {{drop_events: {event: string}[]}} [list]
 * @returns {Transform}
 */
function createNoiseEventDropper(job, list = MIXPANEL_NOISE) {
	const names = new Set(list.drop_events.map(e => e.event));
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(chunk, encoding, callback) {
			const name = chunk?.event;
			if (typeof name === 'string' && names.has(name)) {
				const k = `event:${name}`;
				job.noiseRemoved[k] = (job.noiseRemoved[k] || 0) + 1;
				job.empty++;
				return callback();
			}
			callback(null, chunk);
		}
	});
}

/**
 * Creates a transform stream that checks existence and enforces maxRecords
 * @param {JobConfig} job
 * @returns {Transform}
 */
function createExistenceFilter(job) {
	let terminated = false;
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(chunk, encoding, callback) {
			// If we've already terminated, don't process any more
			if (terminated) {
				return callback();
			}

			// Check maxRecords limit BEFORE processing
			if (job.maxRecords !== null && job.recordsProcessed >= job.maxRecords) {
				// Terminate the stream
				terminated = true;
				// Don't call this.end() - let the stream end naturally when source ends
				return callback();
			}

			// Count ALL records we process, including empty ones
			job.recordsProcessed++;

			// very small chance of mem sampling
			Math.random() <= 0.00005 ? job.memSamp() : null;

			const exists = isNotEmpty(chunk);
			if (exists) {
				callback(null, chunk);
			} else {
				job.empty++;
				// Explicitly null the reference to help GC
				chunk = null;
				callback(); // Skip this item but continue
			}
		}
	});
}

/**
 * Creates a transform stream for vendor transforms
 * @param {JobConfig} job
 * @returns {Transform}
 */
function createVendorTransform(job) {
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(data, encoding, callback) {
			try {
				if (job.vendor && job.vendorTransform) {
					// @ts-ignore - vendor transforms may take heavyObjects as second param
					data = job.vendorTransform(data, job.heavyObjects);
				}
				// Handle null returns from vendor transforms (e.g., PostHog filtering events)
				if (data === null || data === undefined) {
					job.empty++;
					callback(); // Skip this record
				} else {
					callback(null, data);
				}
			} catch (err) {
				callback(err);
			}
		}
	});
}

/**
 * Creates a transform stream for user-defined transforms
 * @param {JobConfig} job
 * @returns {Transform}
 */
function createUserTransform(job) {
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(data, encoding, callback) {
			try {
				if (job.transformFunc) {
					data = job.transformFunc(data, job.heavyObjects);
				}
				// Handle null returns from user transforms (filtering)
				if (data === null || data === undefined) {
					job.empty++;
					callback(); // Skip this record
				} else {
					callback(null, data);
				}
			} catch (err) {
				callback(err);
			}
		}
	});
}

/**
 * Creates a transform stream that flattens arrays
 * Handles "exploded" transforms [{},{},{}] to emit single events {}
 * @returns {Transform}
 */
function createFlattenStream(job) {
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(data, encoding, callback) {
			if (Array.isArray(data)) {
				for (const item of data) {
					this.push(item);
				}
				callback();
			} else {
				callback(null, data);
			}
		}
	});
}

/**
 * Creates a transform stream for deduplication
 * @param {JobConfig} job
 * @returns {Transform}
 */
function createDedupeTransform(job) {
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(data, encoding, callback) {
			try {
				if (job.dedupe) {
					data = job.deduper(data);
				}
				callback(null, data);
			} catch (err) {
				callback(err);
			}
		}
	});
}

/**
 * Creates a transform stream for post-transform existence filter
 * @param {JobConfig} job
 * @returns {Transform}
 */
function createExistenceFilter2(job) {
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(data, encoding, callback) {
			const exists = isNotEmpty(data);
			if (exists) {
				callback(null, data);
			} else {
				job.empty++;
				// Explicitly null the reference to help GC
				data = null;
				callback(); // Skip but continue
			}
		}
	});
}

/**
 * Creates a transform stream for all helper transforms
 * Uses pre-computed array of active transforms for better performance
 * @param {JobConfig} job
 * @returns {Transform}
 */
function createHelperTransforms(job) {
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(data, encoding, callback) {
			try {
				// Iterate through pre-computed active transforms
				for (const transform of job.activeTransforms) {
					// Some transforms mutate data, others return new data
					if (transform.mutates === false) {
						data = transform.fn(data);
						// Filters (e.g. epochFilter) return null to drop a record.
						// Stop processing so later transforms (fixTime, insertIdAdder,
						// jsonFixer) don't throw on the null. callback(null, null) emits
						// no output (Node's transform uses a `!= null` check), so the
						// record is dropped here; the filter already tallied it (outOfBounds).
						if (data == null) break;
					} else {
						transform.fn(data);
					}
				}
				callback(null, data);
			} catch (err) {
				callback(err);
			}
		}
	});
}

/**
 * Creates a transform stream that caches JSON stringification
 * @param {JobConfig} job
 * @param {WeakMap} jsonCache
 * @param {WeakMap} bytesCache
 * @returns {Transform}
 */
function createStringifyCacher(job, jsonCache, bytesCache) {
	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(data, encoding, callback) {
			const exists = isNotEmpty(data);
			if (!exists) {
				job.empty++;
				// Explicitly null the reference to help GC
				data = null;
				callback(); // Skip
				return;
			}

			// Cache byte count only to save memory (~50% reduction)
			const jsonString = JSON.stringify(data);
			const byteLength = Buffer.byteLength(jsonString, 'utf-8');
			job.bytesProcessed += byteLength;

			// jsonCache.set(data, jsonString);  // DISABLED to save memory
			bytesCache.set(data, byteLength);

			callback(null, data);
		}
	});
}

/**
 * Creates a smart batching transform that respects BOTH count and size limits
 * Batches by 2000 records OR 9.85MB (whichever comes first)
 * @param {JobConfig} job
 * @param {WeakMap} bytesCache
 * @returns {Transform}
 */
function createSmartBatcher(job, bytesCache) {
	let buffer = [];
	let currentSize = 0;
	const maxCount = job.recordsPerBatch;
	const maxBytes = Math.floor(job.bytesPerBatch * 0.985); // Target 9.85MB to avoid going over 10MB

	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(chunk, encoding, callback) {
			// Stop batching if we've hit maxRecords
			if (job.maxRecords !== null && job.recordsProcessed > job.maxRecords) {
				return callback();
			}

			// Get cached size or calculate it
			const chunkSize = bytesCache.get(chunk) || Buffer.byteLength(JSON.stringify(chunk), 'utf-8');

			// Check if adding this chunk would exceed limits
			if (buffer.length > 0 && (
				buffer.length >= maxCount ||
				(currentSize + chunkSize > maxBytes)
			)) {
				// Emit current batch
				const batch = buffer;
				buffer = [];
				currentSize = 0;
				this.push(batch);
			}

			// Add chunk to buffer
			buffer.push(chunk);
			currentSize += chunkSize;

			// Check if we've hit the count limit after adding
			if (buffer.length >= maxCount) {
				const batch = buffer;
				buffer = [];
				currentSize = 0;
				callback(null, batch);
			} else {
				callback();
			}
		},
		flush(callback) {
			if (buffer.length > 0) {
				// Only flush if we haven't exceeded maxRecords
				if (job.maxRecords === null || job.recordsProcessed <= job.maxRecords) {
					callback(null, buffer);
				} else {
					callback();
				}
			} else {
				callback();
			}
		}
	});
}

/**
 * Creates a transform stream that batches records by count (DEPRECATED - use createSmartBatcher)
 * @param {number} batchSize
 * @param {number} highWater
 * @param {JobConfig} job
 * @returns {Transform}
 */
function createBatcher(batchSize, highWater = 16, job = null) {
	let buffer = [];
	let recordCount = 0;
	return new Transform({
		objectMode: true,
		highWaterMark: highWater,
		transform(chunk, encoding, callback) {
			// Stop batching if we've hit maxRecords
			if (job && job.maxRecords !== null && job.recordsProcessed > job.maxRecords) {
				return callback();
			}

			buffer.push(chunk);
			if (buffer.length >= batchSize) {
				const batch = buffer;
				buffer = [];
				callback(null, batch);
			} else {
				callback();
			}
		},
		flush(callback) {
			if (buffer.length > 0) {
				// Only flush if we haven't exceeded maxRecords
				if (!job || job.maxRecords === null || job.recordsProcessed <= job.maxRecords) {
					callback(null, buffer);
				} else {
					callback();
				}
			} else {
				callback();
			}
		}
	});
}

/**
 * Creates a transform stream that batches by size using cached bytes
 * @param {JobConfig} job
 * @param {WeakMap} bytesCache
 * @returns {Transform}
 */
function createSizeBatcher(job, bytesCache) {
	let currentBatch = [];
	let currentSize = 0;
	const maxBytes = job.bytesPerBatch; // Use the actual bytesPerBatch setting (10MB)

	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(batch, encoding, callback) {
			// If it's already a batch from the count batcher
			if (Array.isArray(batch)) {
				// Check if this batch needs to be split by size
				const chunks = [];
				let chunk = [];
				let chunkSize = 0;

				for (const item of batch) {
					const itemSize = bytesCache.get(item) || Buffer.byteLength(JSON.stringify(item), 'utf-8');

					if (chunkSize + itemSize > maxBytes && chunk.length > 0) {
						chunks.push(chunk);
						chunk = [];
						chunkSize = 0;
					}

					chunk.push(item);
					chunkSize += itemSize;
				}

				if (chunk.length > 0) {
					chunks.push(chunk);
				}

				// Push all chunks
				for (const c of chunks) {
					this.push(c);
				}
				callback();
			} else {
				// Single item case (shouldn't happen with our pipeline)
				callback(null, [batch]);
			}
		}
	});
}

/**
 * Creates a parallel transform stream for HTTP requests
 * @param {JobConfig} job
 * @param {WeakMap} jsonCache
 * @param {fs.WriteStream} fileStream
 * @returns {Transform}
 */
function createHttpSender(job, jsonCache, fileStream) {
	const flush = job.transport === 'undici' ? flushToMixpanelWithUndici : flushToMixpanel;
	let batchId = 0;
	let lastLogTime = Date.now();

	return new ParallelTransform(job.workers, {
		objectMode: true,
		ordered: false,  // No need to maintain order - reduces memory overhead
		highWaterMark: Math.min(job.workers, 5)  // Cap at 5 batches max to prevent memory bloat with high worker counts
	}, async function(batch, callback) {
		try {
			const thisBatchId = ++batchId;
			job.requests++;
			job.batches++;
			job.addBatchLength(batch.length);

			// Only log batch flushes when throttle is actually paused (memory above threshold)
			const heapUsed = process.memoryUsage().heapUsed / 1024 / 1024;
			const throttleThreshold = job.throttlePauseMB || 3000;
			const now = Date.now();

			// Log if throttled and 10s elapsed
			if (job.verbose && heapUsed > throttleThreshold && now - lastLogTime > 10000) {
				console.log(`    📤 Pipeline draining while paused: Batch #${thisBatchId} sent (heap: ${u.bytesHuman(heapUsed * 1024 * 1024)})`);
				lastLogTime = now;
			}

			// GC handled by memory monitor if aggressiveGC enabled

			if (job.dryRun) {
				// Add batch ID for debugging
				batch._batchId = thisBatchId;
				return callback(null, [null, batch]);
			}

			if (job.writeToFile) {
				batch.forEach(item => {
					// No longer caching JSON strings to save memory
					// const cachedJson = jsonCache.get(item);
					fileStream.write(JSON.stringify(item) + '\n');
				});
				return callback(null, [null, batch]);
			}

			const result = await flush(batch, job);
			callback(null, result);
		} catch (err) {
			callback(err);
		}
	});
}

/**
 * Creates a passthrough stream for logging/verbose output
 * @param {JobConfig} job
 * @param {number} LOG_INTERVAL
 * @returns {Transform}
 */
function createLogger(job, LOG_INTERVAL = 100) {
	let lastLogUpdate = Date.now();

	return new Transform({
		objectMode: true,
		highWaterMark: job.highWater,
		transform(result, encoding, callback) {
			const [response, batch] = result;

			if (job.responseHandler && typeof job.responseHandler === 'function') {
				job.responseHandler(response, batch);
			}

			if (job.dryRun && batch) {
				if (Array.isArray(batch)) {
					// In dry run mode, collect individual records
					batch.forEach(data => {
						// Only push actual data objects, not metadata
						if (data && typeof data === 'object' && data !== batch) {  // Don't push the batch itself
							job.dryRunResults.push(data);
						}
					});
				}
			} else {
				const now = Date.now();
				if (now - lastLogUpdate >= LOG_INTERVAL) {
					// console progress bar — only when verbose/showProgress (writes to stdout)
					if (job.verbose || job.showProgress) {
						counter(job.recordType, job.recordsProcessed, job.requests, job.getEps(), job.success, job.failed, job.bytesProcessed, null, job.empty, job.startTime, job.getRps(), job.getMbps());
					}
					// progress callback (UI/programmatic) — fire whenever provided,
					// independent of console verbosity
					if (typeof job.progressCallback === 'function') {
						job.progressCallback(job.recordType, job.recordsProcessed, job.requests, job.getEps(), job.bytesProcessed);
					}
					lastLogUpdate = now;
				}
			}

			callback(null, result);
		},
		flush(callback) {
			// emit one final progress tick so UI/programmatic consumers can render a terminal 100%
			if (typeof job.progressCallback === 'function') {
				job.progressCallback(job.recordType, job.recordsProcessed, job.requests, job.getEps(), job.bytesProcessed);
			}
			callback();
		}
	});
}

/**
 * the core pipeline
 * @param {import('stream').Readable | null} stream
 * @param {JobConfig} job
 * @param {boolean} toNodeStream
 * @returns {Promise<Transform | ImportResults>} a promise or stream
 */
async function corePipeline(stream, job, toNodeStream = false) {
	const l = logger(job);

	// Special handling for non-streaming operations
	// @ts-ignore
	if (job.recordType === 'table') return flushLookupTable(stream, job);
	// @ts-ignore
	if (job.recordType === 'export' && typeof stream === 'string') return exportEvents(stream, job);
	// @ts-ignore
	if (job.recordType === 'profile-export' && typeof stream === 'string') return exportProfiles(stream, job);
	// @ts-ignore
	if (job.recordType === 'annotations') return replaceAnnotations(stream, job);

	if (job.recordType === 'get-annotations') return getAnnotations(job);
	if (job.recordType === 'delete-annotations') return deleteAnnotations(job);
	if (job.recordType === 'profile-delete') return deleteProfiles(job);

	// Aggressive GC setup (if enabled)
	if (job.aggressiveGC && global.gc) {
		const heapStats = v8.getHeapStatistics();
		l(`Aggressive GC enabled: periodic every 30s + emergency at 90% heap (${(heapStats.heap_size_limit * 0.9 / 1024 / 1024).toFixed(0)} MB)`);
	} else if (job.aggressiveGC && !global.gc) {
		l(`Aggressive GC requested but global.gc not available. Start Node with --expose-gc flag.`);
	}

	let fileStream;
	if (job.writeToFile) {
		fileStream = fs.createWriteStream(job.outputFilePath, { flags: 'a', highWaterMark: job.highWater });
	}

	// Cache for byte sizes only (JSON caching disabled to save memory)
	// const jsonCache = new WeakMap();  // DISABLED - saves ~50% memory
	const jsonCache = null;  // Keep for API compatibility
	const bytesCache = new WeakMap();

	// Create destination stream if needed
	let destinationStream = null;
	if (job.destination) {
		try {
			destinationStream = await createDestinationStream(job.destination, job);
			l(`Destination configured: ${job.destination}`);
		} catch (error) {
			throw new Error(`Failed to create destination stream: ${error.message}`);
		}
	}

	// Create base transform stages
	const stages = [];

	// Add memory monitoring if verbose mode is enabled
	if (job.verbose || job.memoryMonitor) {
		stages.push(createMemoryMonitor(job)); // Monitor memory usage
	}

	// Fast mode: skip all transformations for pre-processed data
	if (job.fastMode) {
		l('Fast mode enabled - skipping all transformations');
		stages.push(
			createExistenceFilter(job),
			createStringifyCacher(job, jsonCache, bytesCache)
		);

		// Add destination tee if needed
		if (destinationStream && !job.destinationOnly) {
			// For dual writing (Mixpanel + destination), add batching first
			stages.push(
				createSmartBatcher(job, bytesCache), // Combined count + size batching
				createTeeStream(destinationStream)
			);
		}

		// Add HTTP sender or destination-only writer
		if (job.destinationOnly) {
			// Write only to destination, skip Mixpanel
			l('Destination-only mode - skipping Mixpanel');
			if (!destinationStream) {
				throw new Error('destination is required when destinationOnly is true');
			}
			// For destination-only, write directly to the destination stream (no batching needed)
			stages.push(
				new Transform({
					objectMode: true,
					highWaterMark: job.highWater,
					transform(record, encoding, callback) {
						// Write single record to destination (not batched)
						// destinationOnly: a record handed to the destination is this mode's success; nothing
						// else counts it (createLogger never folds the response's success into job.success)
						const accepted = destinationStream.write(record);
						job.success++;
						if (!accepted) {
							// Handle backpressure
							destinationStream.once('drain', () => {
								const response = { success: 1, failed: 0 };
								const batch = [record]; // Logger expects a batch array
								callback(null, [response, batch]);
							});
						} else {
							// Pass through for logging in the expected format [response, batch]
							const response = { success: 1, failed: 0 };
							const batch = [record]; // Logger expects a batch array
							callback(null, [response, batch]);
						}
					},
					flush(callback) {
						if (destinationStream) {
							destinationStream.end(callback);
						} else {
							callback();
						}
					}
				}),
				createLogger(job)
			);
		} else {
			// Send to Mixpanel (batching required)
			if (!destinationStream) {
				// Only Mixpanel, add batching
				stages.push(createSmartBatcher(job, bytesCache));
			}
			stages.push(
				createHttpSender(job, jsonCache, fileStream),
				createLogger(job)
			);
		}
	} else {
		// Normal mode: full transformation pipeline
		stages.push(createExistenceFilter(job));
		// filterMixpanelNoise on an input read twice: the prescan indexed the source's deletes
		if (job.deleteIndex) stages.push(createDeleteApplier(job));
		// filterMixpanelNoise drop_events: no prescan needed; not under vendor (that record is not yet in Mixpanel's shape)
		if (job.noiseFilter && !job.vendor) stages.push(createNoiseEventDropper(job));
		stages.push(
			createVendorTransform(job)
			// Note: Vendor transforms are 1:1, no flatten needed
		);

		// identityReplay: translate original ID-merge verbs into simplified dual-ID association events
		// (job.js throws on identityReplay + fastMode; guard anyway since fastMode skips this branch)
		if (job.identityReplay && !job.fastMode) {
			const { createIdentityReplay } = require('./identity-replay.js'); // lazy: avoids cost when unused
			stages.push(createIdentityReplay(job));
		}

		stages.push(
			createUserTransform(job),
			createFlattenStream(job), // User transforms can explode 1 row to multiple
			createDedupeTransform(job),
			createExistenceFilter2(job),
			createHelperTransforms(job),
			createStringifyCacher(job, jsonCache, bytesCache)
		);

		// Add batching and destination handling based on mode
		if (job.destinationOnly) {
			// Write only to destination, skip Mixpanel and batching
			l('Destination-only mode - skipping Mixpanel');
			if (!destinationStream) {
				throw new Error('destination is required when destinationOnly is true');
			}
			// For destination-only, write directly to the destination stream (no batching)
			stages.push(
				new Transform({
					objectMode: true,
					highWaterMark: job.highWater,
					transform(record, encoding, callback) {
						// Write single record to destination (not batched)
						// destinationOnly: a record handed to the destination is this mode's success; nothing
						// else counts it (createLogger never folds the response's success into job.success)
						const accepted = destinationStream.write(record);
						job.success++;
						if (!accepted) {
							// Handle backpressure
							destinationStream.once('drain', () => {
								const response = { success: 1, failed: 0 };
								const batch = [record]; // Logger expects a batch array
								callback(null, [response, batch]);
							});
						} else {
							// Pass through for logging in the expected format [response, batch]
							const response = { success: 1, failed: 0 };
							const batch = [record]; // Logger expects a batch array
							callback(null, [response, batch]);
						}
					},
					flush(callback) {
						if (destinationStream) {
							destinationStream.end(callback);
						} else {
							callback();
						}
					}
				}),
				createLogger(job)
			);
		} else {
			// Send to Mixpanel (requires batching)
			stages.push(createSmartBatcher(job, bytesCache)); // Combined count + size batching

			// Add destination tee if needed
			if (destinationStream) {
				stages.push(createTeeStream(destinationStream));
			}

			// Add HTTP sender
			stages.push(
				createHttpSender(job, jsonCache, fileStream),
				createLogger(job)
			);
		}
	}

	// For createMpStream - return the entry point of the pipeline
	if (toNodeStream) {
		// Create the pipeline by chaining stages
		const pipelineStream = stages.reduce((prev, curr, index) => {
			if (index === 0) return curr;
			return prev.pipe(curr);
		}, null);

		return stages[0]; // Return the first transform in the chain
	}

	// Pipe the input stream through our pipeline
	if (stream) {
		// MEMORY FIX: Don't accumulate results - they're never used!
		// The results array was accumulating every response causing memory leaks
		// const results = [];

		// Get the last stage to listen for results
		const lastStage = stages[stages.length - 1];

		// Log exactly once, on the very first data record
		lastStage.once('data', () => {
			l(`\n\nDATA FLOWING\n`);
		});

		// MEMORY FIX: Don't accumulate results in array
		// Just let them flow through and be garbage collected
		// lastStage.on('data', (result) => {
		//     results.push(result);
		// });

		// Use the promise-based pipeline for proper error handling and completion
		// @ts-ignore - TypeScript doesn't understand the spread correctly
		await pipelinePromise(
			stream,
			...stages
		);

		// Clean up file stream if used
		if (fileStream) {
			fileStream.end();
		}

		// Return the job summary as ImportResults
		return job.summary();
	}

	// Should not reach here
	throw new Error('Stream is required for pipeline');
}

module.exports = {
	corePipeline,
	createNoiseEventDropper
};