const dayjs = require('dayjs');
const dateFormat = `YYYY-MM-DD`;
// @ts-ignore
const u = require('ak-tools');
const transforms = require('./transforms.js');
const { ampEventsToMp, ampUserToMp, ampGroupToMp } = require('../vendor/amplitude.js');
const { heapEventsToMp, heapUserToMp, heapGroupToMp, heapParseErrorHandler } = require('../vendor/heap.js');
const { gaEventsToMp, gaUserToMp, gaGroupsToMp } = require('../vendor/ga4.js');
const { mParticleEventsToMixpanel, mParticleUserToMixpanel, mParticleGroupToMixpanel } = require('../vendor/mparticle.js');
const { postHogEventsToMp, postHogPersonToMpProfile } = require('../vendor/posthog.js');
const { mixpanelEventsToMixpanel } = require('../vendor/mixpanel.js');
const { juneEventsToMp, juneUserToMp, juneGroupToMp } = require('../vendor/june.js');

// Lazy load to avoid circular dependency: parsers.js → validators.js → job.js → parsers.js
let _buildMapFromPath = null;
function getBuildMapFromPath() {
	if (!_buildMapFromPath) {
		_buildMapFromPath = require('./parsers.js').buildMapFromPath;
	}
	return _buildMapFromPath;
}

/**
 * Simple instance-specific timer to replace ak-tools global timer
 * Preserves the same API but avoids global state conflicts
 */
class SimpleTimer {
	constructor() {
		this.startTime = null;
		this.endTime = null;
		this.isRunning = false;
	}

	start() {
		this.startTime = Date.now();
		this.endTime = null;
		this.isRunning = true;
		return this;
	}

	stop(verbose = false) {
		if (this.isRunning) {
			this.endTime = Date.now();
			this.isRunning = false;
		}
		return this;
	}

	report(verbose = false) {
		const end = this.endTime || Date.now();
		const start = this.startTime || end;
		const delta = end - start;

		// Format human readable time
		let human;
		if (delta < 1000) {
			human = `${delta}ms`;
		} else if (delta < 60000) {
			human = `${(delta / 1000).toFixed(1)}s`;
		} else if (delta < 3600000) {
			const minutes = Math.floor(delta / 60000);
			const seconds = Math.floor((delta % 60000) / 1000);
			human = `${minutes}m ${seconds}s`;
		} else {
			const hours = Math.floor(delta / 3600000);
			const minutes = Math.floor((delta % 3600000) / 60000);
			human = `${hours}h ${minutes}m`;
		}

		return {
			delta,
			human,
			startTime: this.startTime,
			endTime: this.endTime
		};
	}
}

/** @typedef {import('../index.js').Creds} Creds */
/** @typedef {import('../index.js').Options} Options */

/**
 * a singleton to hold state about the imported data
 * @example
 * const importJob = new Job(creds, opts)
 * @class 
 * @param {Creds} creds - mixpanel project credentials
 * @param {Options} opts - options for import
 * @method summary summarize state of import
*/
class Job {
	/**
	 * @param  {Creds} creds
	 * @param  {Options} [opts]
	 */
	constructor(creds, opts = {}) {
		// ? credentials
		// Allow empty credentials for dry runs and data transformation operations
		const allowEmptyCredentials = opts.dryRun || opts.writeToFile || opts.fixData || opts.destinationOnly;
		if (!creds && !allowEmptyCredentials) throw new Error('no credentials provided!');

		// Use empty object if allowed without creds
		const safeCreds = creds || {};

		/** @type {string} service account username */
		this.acct = safeCreds.acct || ``;

		/** @type {string} service account secret */
		this.pass = safeCreds.pass || ``;

		/** @type {string} project id */
		this.project = safeCreds.project ? String(safeCreds.project) : ``;

		/** @type {string} workspace id */
		this.workspace = safeCreds.workspace ? String(safeCreds.workspace) : ``;

		/** @type {string} org id */
		this.org = safeCreds.org ? String(safeCreds.org) : ``;

		/** @type {string} api secret (deprecated auth) */
		this.secret = safeCreds.secret || ``;

		/** @type {string} bearer token */
		this.bearer = safeCreds.bearer || ``;

		/** @type {string} project token */
		this.token = safeCreds.token || ``;

		/** @type {string} second token for export / import */
		this.secondToken = safeCreds.secondToken || ``;

		/** @type {string} lookup table id */
		this.lookupTableId = safeCreds.lookupTableId || ``;

		/** @type {string} group key id */
		this.groupKey = safeCreds.groupKey || (opts.groupKey ? String(opts.groupKey) : '') || ``;

		/** @type {string} start time of the job */
		this.startTime = new Date().toISOString();

		/** @type {string|null} end time of the job */
		this.endTime = null;

		/** @type {Set} used if de-dupe is on */
		this.hashTable = new Set();

		/** @type {Array} used to calculate memory usage */
		this.memorySamples = [];

		/** @type {boolean|null} was the data loaded into memory or streamed? */
		this.wasStream = null;

		/** @type {Array} results of dry run */
		this.dryRunResults = [];

		/** @type {Object} storage for invalid records */
		this.badRecords = {};

		/** @type {Array} tuple of keys for insert_id */
		this.insertIdTuple = opts.insertIdTuple || [];

		/** @type {string} scd label */
		this.scdLabel = opts.scdLabel || '';

		/** @type {string} scd key */
		this.scdKey = opts.scdKey || '';

		/** @type {string} scd type */
		this.scdType = opts.scdType || 'string';

		/** @type {string} scd id */
		this.scdId = opts.scdId || '';

		/** @type {string} scd prop id */
		this.scdPropId = opts.scdPropId || '';
		/** @type {string} transport mechanism to use for sending data (default: undici for better performance) */
		this.transport = opts.transport || 'undici';

		/** @type {string} Google Cloud project ID for GCS operations */
		this.gcpProjectId = opts.gcpProjectId || safeCreds.gcpProjectId || 'mixpanel-gtm-training';

		/** @type {string} Path to GCS service account credentials JSON file (optional, defaults to ADC) */
		this.gcsCredentials = opts.gcsCredentials || safeCreds.gcsCredentials || '';

		/** @type {string} AWS S3 access key ID for S3 operations */
		this.s3Key = opts.s3Key || safeCreds.s3Key || '';

		/** @type {string} AWS S3 secret access key for S3 operations */
		this.s3Secret = opts.s3Secret || safeCreds.s3Secret || '';

		/** @type {string} AWS S3 region for S3 operations */
		this.s3Region = opts.s3Region || safeCreds.s3Region || '';

		this.dimensionMaps = opts.dimensionMaps || []; //dimension map for scd
		this.maxRecords = opts.maxRecords !== undefined ? opts.maxRecords : null; //maximum records to process before stopping stream
		this.heavyObjects = opts.heavyObjects || {}; //used to store heavy objects
		this.insertHeavyObjects = async function (arrayOfKeysAndFilesPaths = this.dimensionMaps) {
			if (Object.keys(this.heavyObjects).length === 0) {
				for (const keyFilePath of arrayOfKeysAndFilesPaths) {
					const { filePath, keyOne, keyTwo, label = u.makeName(3, '-') } = keyFilePath;
					const buildMapFromPath = getBuildMapFromPath();
					const result = await buildMapFromPath(filePath, keyOne, keyTwo, this);
					this.heavyObjects[label] = result;
				}
			}
		};

		this.responseHandler = opts.responseHandler || noop; //function to handle responses

		// ? export stuff
		if (opts.limit) {
			this.limit = opts.limit;
		}
		if (opts.whereClause) {
			this.whereClause = opts.whereClause;
		}

		// ? arbitrary export params
		this.params = opts.params || {};

		//? dates
		if (opts.start) {
			this.start = dayjs(opts.start).format(dateFormat);
		}
		else {
			this.start = dayjs().subtract(30, 'd').format(dateFormat);

		}
		if (opts.end) {
			this.end = dayjs(opts.end).format(dateFormat);
		}

		else {
			this.end = dayjs().format(dateFormat);
		}

		if (opts.cohortId) {
			try {
				if (typeof opts.cohortId === 'string') this.cohort_id = parseInt(opts.cohortId);
				else this.cohortId = opts.cohortId;
			}
			catch (e) {
				console.error('cohort_id must be an integer');
				throw e;
			}
		}

		if (opts.dataGroupId) {
			// Hack: prevent negative dataGroupId from scd endpoint
			if (opts.recordType === "scd") {
				if (opts.dataGroupId?.startsWith('-')) this.dataGroupId = opts.dataGroupId.split("-")[1];
				else this.dataGroupId = opts.dataGroupId;
			}
			else {
				this.dataGroupId = opts.dataGroupId;
			}

		}

		// ? string options
		this.recordType = opts.recordType || `event`; // event, user, group or table		
		this.streamFormat = opts.streamFormat || "";
		this.region = opts.region || `US`; // US or EU or IN
		/** @type {import('../index.d.ts').Regions | ''} */
		this.secondRegion = opts.secondRegion || ''; // US or EU or IN; used for exports => import
		/** @type {import('../index.d.ts').Vendors} */
		this.vendor = opts.vendor || ''; // heap or amplitude

		// ? number options
		this.recordsPerBatch = opts.recordsPerBatch || 2000; // records in each req; max 2000 (200 for groups)
		this.bytesPerBatch = opts.bytesPerBatch || 9.8 * 1024 * 1024; // max bytes in each req (9.8MB = 10276045, safely below 10MB limit)
		this.maxRetries = opts.maxRetries ?? 10; // number of times to retry a batch; ?? so 0 disables retries
		this.timeOffset = opts.timeOffset || 0; // utc hours offset
		this.compressionLevel = opts.compressionLevel ?? 6; // gzip compression level; ?? so 0 (store, no compression) is honored
		this.workers = opts.workers || 50; // number of workers to use
		// Stream buffer size - balances memory vs throughput
		if (typeof opts.highWater === 'number' && opts.highWater > 0) {
			this.highWater = opts.highWater;
		} else {
			// Auto-calculate: workers * 10 (optimized for performance)
			this.highWater = Math.min(this.workers * 10, 500);
		}
		this.epochStart = opts.epochStart || 0; // start date for epoch
		this.epochEnd = opts.epochEnd || 9991427224; // end date for epoch; i will die many years before this is a problem

		if (opts.concurrency) this.workers = opts.concurrency; // alias for workers

		// Warn if workers exceed what undici pool can efficiently handle
		if (this.transport === 'undici' && this.workers > 30) {
			// console.warn(`⚠️  High worker count (${this.workers}) may exceed connection pool capacity.`);
			// console.warn(`   Consider using 30 or fewer workers for optimal performance with undici.`);
		}

		// ? don't allow batches bigger than API limits
		if (this.recordType === 'event' && this.recordsPerBatch > 2000) this.recordsPerBatch = 2000;
		if (this.recordType === 'user' && this.recordsPerBatch > 2000) this.recordsPerBatch = 2000;
		if (this.recordType === 'group' && this.recordsPerBatch > 2000) this.recordsPerBatch = 2000;

		// ? boolean options
		this.compress = u.isNil(opts.compress) ? true : opts.compress; //gzip data (events only)
		this.strict = u.isNil(opts.strict) ? true : opts.strict; // use strict mode?
		this.logs = u.isNil(opts.logs) ? false : opts.logs; //create log file
		this.where = u.isNil(opts.where) ? undefined : opts.where; // where to put logs
		this.verbose = u.isNil(opts.verbose) ? false : opts.verbose;  // print to stdout?
		this.showProgress = u.isNil(opts.showProgress) ? false : opts.showProgress; // show progress bar
		this.progressCallback = opts.progressCallback || null; // optional callback for progress updates (used by UI WebSocket)
		this.fixData = u.isNil(opts.fixData) ? false : opts.fixData; //apply transforms on the data
		this.fixTime = u.isNil(opts.fixTime) ? false : opts.fixTime; //fix time to utc
		this.fixJson = u.isNil(opts.fixJson) ? false : opts.fixJson; //fix json
		this.matchMixpanelDefaults = u.isNil(opts.matchMixpanelDefaults) ? false : opts.matchMixpanelDefaults; //rename warehouse-style keys to Mixpanel reserved/default property names
		this.removeNulls = u.isNil(opts.removeNulls) ? false : opts.removeNulls; //remove null fields
		this.flattenData = u.isNil(opts.flattenData) ? false : opts.flattenData; //flatten nested properties
		this.abridged = u.isNil(opts.abridged) ? false : opts.abridged; //false = store full responses for better debugging
		this.forceStream = u.isNil(opts.forceStream) ? true : opts.forceStream; //don't ever buffer files into memory
		this.dedupe = u.isNil(opts.dedupe) ? false : opts.dedupe; //remove duplicate records
		this.createProfiles = u.isNil(opts.createProfiles) ? false : opts.createProfiles; //remove duplicate records
		this.dryRun = u.isNil(opts.dryRun) ? false : opts.dryRun; //don't actually send data
		this.writeToFile = u.isNil(opts.writeToFile) ? false : opts.writeToFile; //write to file instead of sending
		this.destination = opts.destination || null; //path to write output (local file or gs://bucket/path or s3://bucket/path)
		this.destinationOnly = u.isNil(opts.destinationOnly) ? false : opts.destinationOnly; //skip Mixpanel, only write to destination

		/** @type {string} resolved authentication info - MUST be set after dryRun, writeToFile, destinationOnly and fixData: each lets auth be empty */
		this.auth = this.resolveProjInfo();

		this.http2 = u.isNil(opts.http2) ? false : opts.http2; //use http2
		this.addToken = u.isNil(opts.addToken) ? false : opts.addToken; //add token to each record
		this.isGzip = u.isNil(opts.isGzip) ? false : opts.isGzip; //force treat input as gzipped (overrides extension detection)
		this.shouldWhiteBlackList = false;
		this.shouldEpochFilter = false;
		this.shouldAddTags = false;
		this.shouldApplyAliases = false;
		this.shouldCreateInsertId = false;
		this.outputFilePath = opts.outputFilePath || './mixpanel-transform.json'; //where to write the file
		this.skipWriteToDisk = u.isNil(opts.skipWriteToDisk) ? false : opts.skipWriteToDisk; //don't write to disk
		this.keepBadRecords = u.isNil(opts.keepBadRecords) ? false : opts.keepBadRecords; //keep bad records (disabled by default to prevent memory leaks)
		this.aggressiveGC = u.isNil(opts.aggressiveGC) ? false : opts.aggressiveGC; //enable aggressive garbage collection (periodic + emergency)
		this.memoryMonitor = u.isNil(opts.memoryMonitor) ? false : opts.memoryMonitor; //enable memory monitoring without verbose mode

		// ? throttling options for cloud storage
		this.throttleGCS = u.isNil(opts.throttleGCS) ? false : opts.throttleGCS; //enable memory-based throttling for GCS
		this.throttleMemory = u.isNil(opts.throttleMemory) ? false : opts.throttleMemory; //alias for throttleGCS
		this.throttlePauseMB = opts.throttlePauseMB || 1500; //memory threshold to pause cloud downloads (MB)
		this.throttleResumeMB = opts.throttleResumeMB || 1000; //memory threshold to resume cloud downloads (MB)
		this.throttleMaxBufferMB = opts.throttleMaxBufferMB || 2000; //max buffer size for BufferQueue (MB)

		// Cloud source read failure handling (prevents indefinite hangs on stalled/reset sockets)
		this.cloudReadIdleTimeout = u.isNil(opts.cloudReadIdleTimeout) ? 120000 : opts.cloudReadIdleTimeout; //abort a cloud read after N ms with zero bytes (0 = disable)
		this.cloudReadRequestTimeout = u.isNil(opts.cloudReadRequestTimeout) ? 0 : opts.cloudReadRequestTimeout; //GCS createReadStream request timeout (0 = client default)

		// Best-effort stall resume for GCS reads (see components/resilient-source.js):
		// reopen the object at the last-received compressed byte offset via a range
		// read; on any uncertainty, fall back to failing the job exactly as today.
		this.resumeOnStall = u.isNil(opts.resumeOnStall) ? false : opts.resumeOnStall; //attempt GCS range-read resume on stalled/reset reads (JSON/JSONL only)
		this.cloudResumeAttempts = u.isNil(opts.cloudResumeAttempts) ? 3 : opts.cloudResumeAttempts; //max consecutive no-progress resume attempts per file
		this.cloudRetryBackoffMs = u.isNil(opts.cloudRetryBackoffMs) ? 1000 : opts.cloudRetryBackoffMs; //base backoff for cloud open-retry + resume attempts
		this.cloudStreamCallback = opts.cloudStreamCallback || null; //optional callback for cloud stream lifecycle events (stall/resume-attempt/resume-success/resume-fail/file-skip-missing/open-retry)

		// ? pipeline shape options (destination / destinationOnly are set above, before resolveProjInfo)
		this.fastMode = u.isNil(opts.fastMode) ? false : opts.fastMode; //skip all transformations for pre-processed data
		this.filterMixpanelNoise = u.isNil(opts.filterMixpanelNoise) ? true : opts.filterMixpanelNoise; //delete Mixpanel-internal keys that hide events (events only)

		this.v2_compat = u.isNil(opts.v2_compat) ? false : opts.v2_compat; //automatically set distinct_id from $user_id or $device_id (events only)

		// ? identity replay options (original → simplified ID-merge translation)
		// stored as-passed; deep normalization happens in the stage's normalizeOptions (components/identity-replay.js)
		this.identityReplay = opts.identityReplay || null;
		this.identityReplayStats = null; //telemetry; set by the identity-replay stage at _flush
		if (this.identityReplay) {
			if (this.fastMode) throw new Error('identityReplay is incompatible with fastMode');
			if (!['event', 'export-import-event'].includes(this.recordType)) {
				throw new Error(`identityReplay requires recordType 'event' or 'export-import-event' (got '${this.recordType}')`);
			}
			if (!this.identityReplay.isUserId) throw new Error('identityReplay requires isUserId (a function, RegExp, or regex string)');
			if (this.v2_compat) {
				// library discipline: no unconditional console output from a constructor
				if (this.verbose) console.warn('⚠️  identityReplay and v2_compat are mutually exclusive; identityReplay wins... disabling v2_compat');
				this.v2_compat = false;
			}
			// exported rows arrive FLAT (streamEvents spreads properties to the root);
			// the replay rewrite contract depends on ezTransforms re-nesting them
			if (this.recordType === 'export-import-event' && !this.fixData) this.fixData = true;
		}

		// filterMixpanelNoise: the default does nothing where it cannot apply; only an explicit true is an error
		const noiseRecordTypes = ['event', 'export-import-event'];
		if (opts.filterMixpanelNoise === true) {
			if (this.fastMode) throw new Error('filterMixpanelNoise: true is incompatible with fastMode (fastMode skips every transform)');
			if (!noiseRecordTypes.includes(this.recordType)) {
				throw new Error(`filterMixpanelNoise: true requires recordType 'event' or 'export-import-event' (got '${this.recordType}')`);
			}
		}
		this.noiseRemoved = {};
		this.noiseSeen = {};
		this.noiseDeletesApplied = false; //set by parsers.js prescanDeletes when it indexed the source's $delete events
		this.deleteIndex = null; //the source's $delete events (components/deletes.js), when applied
		if (this.filterMixpanelNoise && !this.fastMode && noiseRecordTypes.includes(this.recordType)) {
			this.noiseFilter = transforms.noiseFilter(this);
		}

		/** @type {string} directive for profile operations ($set, $set_once, $append, $increment, etc.) */
		this.directive = opts.directive || '$set'; //directive for profile operations (user and group profiles) - defaults to $set

		// ? tagging options
		this.tags = parse(opts.tags) || {}; //tags for the import		
		this.aliases = parse(opts.aliases) || {}; //aliases for the import
		this.vendorOpts = parse(opts.vendorOpts) || {}; //options for vendor transforms

		// ? whitelist/blacklist options
		this.eventWhitelist = parse(opts.eventWhitelist) || [];
		this.eventBlacklist = parse(opts.eventBlacklist) || [];
		this.propKeyWhitelist = parse(opts.propKeyWhitelist) || [];
		this.propKeyBlacklist = parse(opts.propKeyBlacklist) || [];
		this.propValWhitelist = parse(opts.propValWhitelist) || [];
		this.propValBlacklist = parse(opts.propValBlacklist) || [];
		this.comboWhiteList = parse(opts.comboWhiteList) || {};
		this.comboBlackList = parse(opts.comboBlackList) || {};
		this.scrubProps = parse(opts.scrubProps) || [];

		// @ts-ignore backwards compatibility
		if (opts?.scrubProperties) this.scrubProps = parse(opts.scrubProperties) || [];
		this.dropColumns = parse(opts.dropColumns) || [];

		// ? transform options
		this.transformFunc = opts.transformFunc || null;
		this.vendorTransform = null;
		this.ezTransform = noop;
		this.nullRemover = noop;
		this.UTCoffset = noop;
		this.addTags = noop;
		this.applyAliases = noop;
		this.deduper = noop;
		this.whiteAndBlackLister = noop;

		this.epochFilter = noop;
		this.flattener = noop;
		this.insertIdAdder = noop;
		this.jsonFixer = noop;
		this.propertyScrubber = noop;
		this.parseErrorHandler = opts.parseErrorHandler || returnEmpty(this);
		this.tokenAdder = noop;
		this.v2CompatTransform = noop;
		this.scdTransform = noop;
		this.timeTransform = noop;
		this.mixpanelDefaultsMatcher = noop;

		// ? transform conditions
		if (this.fixData || this.recordType?.includes('export-import')) this.ezTransform = transforms.ezTransforms(this);
		if (this.fixJson) this.jsonFixer = transforms.fixJson();
		if (this.removeNulls) this.nullRemover = transforms.removeNulls();
		if (this.timeOffset) this.UTCoffset = transforms.UTCoffset(this.timeOffset);
		if (this.dedupe) this.deduper = transforms.dedupeRecords(this);
		if (this.flattenData) this.flattener = transforms.flattenProperties(".");
		if (this.addToken) this.tokenAdder = transforms.addToken(this);
		if (this.v2_compat && this.recordType === 'event') this.v2CompatTransform = transforms.setDistinctIdFromV2Props();
		if (this.recordType === 'scd') this.scdTransform = transforms.scdTransform(this);
		if (this.recordType === 'event' && this.fixTime) this.timeTransform = transforms.fixTime();
		if (this.matchMixpanelDefaults) this.mixpanelDefaultsMatcher = transforms.matchMixpanelDefaults(this);

		if (this.insertIdTuple.length > 0 && this.recordType === 'event') {
			this.shouldCreateInsertId = true;
			this.insertIdAdder = transforms.addInsert(this.insertIdTuple);
		}
		if (Object.keys(this.tags).length > 0) {
			this.shouldAddTags = true;
			this.addTags = transforms.addTags(this);
		}
		if (Object.keys(this.aliases).length > 0) {
			this.shouldApplyAliases = true;
			this.applyAliases = transforms.applyAliases(this);
		}
		const whiteOrBlacklist = {
			eventWhitelist: this.eventWhitelist,
			eventBlacklist: this.eventBlacklist,
			propKeyWhitelist: this.propKeyWhitelist,
			propKeyBlacklist: this.propKeyBlacklist,
			propValWhitelist: this.propValWhitelist,
			propValBlacklist: this.propValBlacklist,
			comboWhiteList: this.comboWhiteList,
			comboBlackList: this.comboBlackList
		};
		if (Object.values(whiteOrBlacklist).some(array => array.length >= 1)) {
			this.whiteAndBlackLister = transforms.whiteAndBlackLister(this, whiteOrBlacklist);
			this.shouldWhiteBlackList = true;
		}
		if (Object.keys(this.comboWhiteList).length > 0 || Object.keys(this.comboBlackList).length > 0) {
			this.whiteAndBlackLister = transforms.whiteAndBlackLister(this, whiteOrBlacklist);
			this.shouldWhiteBlackList = true;
		}

		if (opts.epochStart || opts.epochEnd) {
			this.shouldEpochFilter = true;
			this.epochFilter = transforms.epochFilter(this);
		}

		if (this.scrubProps.length > 0) {
			this.propertyScrubber = transforms.scrubProperties(this.scrubProps);
		}
		if (this.dropColumns.length > 0) {
			this.columnDropper = transforms.dropColumns(this.dropColumns);
		}

		// Pre-compute active transforms for performance
		this.activeTransforms = [];
		if (this.shouldApplyAliases) this.activeTransforms.push({ name: 'applyAliases', fn: this.applyAliases });
		if (this.recordType === "scd") this.activeTransforms.push({ name: 'scdTransform', fn: this.scdTransform, mutates: false });
		if (this.fixData) this.activeTransforms.push({ name: 'ezTransform', fn: this.ezTransform, mutates: false });
		if (this.matchMixpanelDefaults) this.activeTransforms.push({ name: 'matchMixpanelDefaults', fn: this.mixpanelDefaultsMatcher, mutates: false });
		if (this.v2_compat) this.activeTransforms.push({ name: 'v2CompatTransform', fn: this.v2CompatTransform, mutates: false });
		if (this.removeNulls) this.activeTransforms.push({ name: 'nullRemover', fn: this.nullRemover });
		if (this.timeOffset) this.activeTransforms.push({ name: 'UTCoffset', fn: this.UTCoffset });
		if (this.shouldAddTags) this.activeTransforms.push({ name: 'addTags', fn: this.addTags });
		if (this.shouldWhiteBlackList) this.activeTransforms.push({ name: 'whiteAndBlackLister', fn: this.whiteAndBlackLister, mutates: false });
		if (this.shouldEpochFilter) this.activeTransforms.push({ name: 'epochFilter', fn: this.epochFilter, mutates: false });
		if (this.propertyScrubber) this.activeTransforms.push({ name: 'propertyScrubber', fn: this.propertyScrubber });
		if (this.columnDropper) this.activeTransforms.push({ name: 'columnDropper', fn: this.columnDropper });
		if (this.flattenData) this.activeTransforms.push({ name: 'flattener', fn: this.flattener });
		if (this.fixJson) this.activeTransforms.push({ name: 'jsonFixer', fn: this.jsonFixer });
		if (this.shouldCreateInsertId) this.activeTransforms.push({ name: 'insertIdAdder', fn: this.insertIdAdder });
		if (this.addToken) this.activeTransforms.push({ name: 'tokenAdder', fn: this.tokenAdder });
		if (this.fixTime) this.activeTransforms.push({ name: 'timeTransform', fn: this.timeTransform });
		if (this.noiseFilter) this.activeTransforms.push({ name: 'noiseFilter', fn: this.noiseFilter }); // must stay last

		this.vendor = opts.vendor || '';


		// ? counters
		this.recordsProcessed = 0;
		this.success = 0;
		this.failed = 0;
		this.retries = 0;
		this.batches = 0;
		this.requests = 0;
		this.empty = 0;
		this.rateLimited = 0;
		this.serverErrors = 0;
		this.clientErrors = 0;
		this.bytesProcessed = 0;
		this.outOfBounds = 0;
		this.duplicates = 0;
		this.whiteListSkipped = 0;
		this.blackListSkipped = 0;
		this.batchLengths = [];
		this.lastBatchLength = 0;
		this.unparsable = 0;

		// Cloud read resilience telemetry (mutated by components/resilient-source.js
		// and the multi-file cloud loops in components/parsers.js).
		// Reserved for a future design: filesRestarted (nothing restarts from zero today).
		this.stallsDetected = 0;
		this.resumesAttempted = 0;
		this.resumesSucceeded = 0;
		this.filesSkippedMissing = 0;
		this.bytesResumed = 0;

		// Instance-specific timer to avoid global conflicts
		this.timer = new SimpleTimer();
		this.timer.start();

		// Memory management for large jobs
		this.maxBatchLengths = 1000; // Limit batch length tracking
		this.maxMemorySamples = 100; // Limit memory samples
		this.maxBadRecordsPerMessage = 100; // Limit bad records per error message
		this.maxBadRecordMessages = 50; // Limit number of distinct error messages

		// ? requests
		/** @type {'POST' | 'GET' | 'PUT' | 'PATCH'} */
		this.reqMethod = "POST";
		this.contentType = "application/json";
		this.encoding = "";
		this.responses = [];
		this.errors = {};  // Always an object for counting errors

		// SCD cannot be strict mode -_-
		if (this.recordType === "scd") this.strict = false;

		// ? validate recordType - reject plural forms with clear error message
		const invalidPluralTypes = {
			'events': 'event',
			'users': 'user',
			'groups': 'group',
			'tables': 'table'
		};

		if (invalidPluralTypes[this.recordType]) {
			const correctType = invalidPluralTypes[this.recordType];
			throw new Error(
				`Invalid recordType: "${this.recordType}" (plural form not allowed)\n` +
				`Please use the singular form: "${correctType}"\n` +
				`Valid options are: "event", "user", "group", "table", "export", "scd", "export-import"`
			);
		}

		// Validate recordType is one of the allowed values
		const validRecordTypes = ['event', 'user', 'group', 'table', 'export', 'scd', 'export-import-', 'profile-export', 'profile-delete'];
		if (this.recordType && !validRecordTypes.some(t => this.recordType.includes(t))) {
			throw new Error(
				`Invalid recordType: "${this.recordType}"\n` +
				`Valid options are: ${validRecordTypes.join(', ')}`
			);
		}

		// ? headers for lookup tables
		if (this.recordType === "table") {
			this.reqMethod = 'PUT';
			this.contentType = 'text/csv';
			this.fixData = false;
		}

		// ? headers for exports
		if (this.recordType === "export") {
			this.reqMethod = 'GET';
		}
		this.file = "";
		this.folder = "";


	}

	// ? props
	version = this.getVersion();
	lineByLineFileExt = ['.txt', '.jsonl', '.ndjson', '.json'];
	objectModeFileExt = [];
	tableFileExt = ['.csv', '.tsv'];
	otherFormats = ['.parquet'];
	// Add gzipped variants for local file support
	gzippedLineByLineFileExt = ['.txt.gz', '.jsonl.gz', '.ndjson.gz', '.json.gz'];
	gzippedObjectModeFileExt = [];
	gzippedTableFileExt = ['.csv.gz', '.tsv.gz'];
	gzippedOtherFormats = ['.parquet.gz'];
	supportedFileExt = [...this.lineByLineFileExt, ...this.objectModeFileExt, ...this.tableFileExt, ...this.otherFormats, ...this.gzippedLineByLineFileExt, ...this.gzippedObjectModeFileExt, ...this.gzippedTableFileExt, ...this.gzippedOtherFormats];
	endpoints = {
		us: {
			event: `https://api.mixpanel.com/import`,
			scd: `https://api.mixpanel.com/import`,
			user: `https://api.mixpanel.com/engage`,
			group: `https://api.mixpanel.com/groups`,
			table: `https://api.mixpanel.com/lookup-tables/`,
			export: `https://data.mixpanel.com/api/2.0/export`,
			"profile-export": `https://mixpanel.com/api/2.0/engage`,
			"export-import-event": `https://data.mixpanel.com/api/2.0/export`,
			"export-import-profile": `https://mixpanel.com/api/2.0/engage`,
			"export-import-group": `https://mixpanel.com/api/2.0/engage`
		},
		eu: {
			event: `https://api-eu.mixpanel.com/import`,
			scd: `https://api-eu.mixpanel.com/import`,
			user: `https://api-eu.mixpanel.com/engage`,
			group: `https://api-eu.mixpanel.com/groups`,
			table: `https://api-eu.mixpanel.com/lookup-tables/`,
			export: `https://data-eu.mixpanel.com/api/2.0/export`,
			"profile-export": `https://eu.mixpanel.com/api/2.0/engage`,
			"export-import-event": `https://data-eu.mixpanel.com/api/2.0/export`,
			"export-import-profile": `https://eu.mixpanel.com/api/2.0/engage`,
			"export-import-group": `https://eu.mixpanel.com/api/2.0/engage`
		},
		in: {
			event: `https://api-in.mixpanel.com/import`,
			scd: `https://api-in.mixpanel.com/import`,
			user: `https://api-in.mixpanel.com/engage`,
			group: `https://api-in.mixpanel.com/groups`,
			table: `https://api-in.mixpanel.com/lookup-tables/`,
			export: `https://data-in.mixpanel.com/api/2.0/export`,
			"profile-export": `https://in.mixpanel.com/api/2.0/engage`,
			"export-import-event": `https://data-in.mixpanel.com/api/2.0/export`,
			"export-import-profile": `https://in.mixpanel.com/api/2.0/engage`,
			"export-import-group": `https://in.mixpanel.com/api/2.0/engage`
		}

	};

	// ? get/set	
	/** 
	 * Get the record type
	 * @returns {string} The record type
	 */
	get type() {
		return this.recordType;
	}

	/** 
	 * Get the Mixpanel API URL for the current record type and region
	 * @returns {string} The API endpoint URL
	 */
	get url() {
		let url = this.endpoints[this.region.toLowerCase()][this.recordType.toLowerCase()];
		if (this.recordType === "table") url += this.lookupTableId;
		return url;
	}

	/**
	 * Get the current job options as an object
	 * @returns {Object} Current job configuration options
	 */
	get opts() {
		const { recordType, compress, workers, region, recordsPerBatch, bytesPerBatch, strict, logs, fixData, streamFormat, transformFunc } = this;
		return { recordType, compress, workers, region, recordsPerBatch, bytesPerBatch, strict, logs, fixData, streamFormat, transformFunc };
	}
	get creds() {
		const { acct, pass, project, secret, token, lookupTableId, groupKey, auth, bearer, workspace } = this;
		return { acct, pass, project, secret, token, lookupTableId, groupKey, auth, bearer, workspace };
	}
	// @ts-ignore
	set batchSize(chunkSize) {
		this.recordsPerBatch = chunkSize;
	}
	// @ts-ignore
	set transform(fn) {
		this.transformFunc = fn;
	}

	// ? methods

	async init() {
		// await job.insertHeavyObjects(job.dimensionMaps)
		await this.insertHeavyObjects();

		//setup the vendor transforms
		if (this.vendor) {
			let vendorTransformFunc = noop;
			const chosenVendor = this.vendor.toLowerCase();
			const recordType = this.recordType?.toLowerCase();
			switch (chosenVendor) {
				case 'mixpanel':
					switch (recordType) {
						case 'event':
							vendorTransformFunc = mixpanelEventsToMixpanel(this.vendorOpts);
							break;
						default:
							vendorTransformFunc = mixpanelEventsToMixpanel(this.vendorOpts);
							break;
					}
					break;
				case 'amplitude':
					switch (recordType) {
						case 'event':
							vendorTransformFunc = ampEventsToMp(this.vendorOpts);
							break;
						case 'user':
							//ALWAYS dedupe user profiles for amplitude
							this.dedupe = true;
							this.deduper = transforms.dedupeRecords(this);
							vendorTransformFunc = ampUserToMp(this.vendorOpts);
							break;
						case 'group':
							vendorTransformFunc = ampGroupToMp(this.vendorOpts);
							break;
						default:
							vendorTransformFunc = ampEventsToMp(this.vendorOpts);
							break;
					}
					break;

				case 'heap':
					this.parseErrorHandler = heapParseErrorHandler;
					switch (recordType) {
						case 'event':
							vendorTransformFunc = heapEventsToMp(this.vendorOpts);
							break;
						case 'user':
							vendorTransformFunc = heapUserToMp(this.vendorOpts);
							break;
						case 'group':
							vendorTransformFunc = heapGroupToMp(this.vendorOpts);
							break;
						default:
							vendorTransformFunc = heapEventsToMp(this.vendorOpts);
							break;
					}
					break;

				case 'ga4':
					switch (recordType) {
						case 'event':
							vendorTransformFunc = gaEventsToMp(this.vendorOpts);
							break;
						case 'user':
							//ALWAYS dedupe user profiles for ga4
							this.dedupe = true;
							this.deduper = transforms.dedupeRecords(this);
							vendorTransformFunc = gaUserToMp(this.vendorOpts);
							break;
						case 'group':
							vendorTransformFunc = gaGroupsToMp(this.vendorOpts);
							break;
						default:
							vendorTransformFunc = gaEventsToMp(this.vendorOpts);
							break;
					}
					break;
				case 'mparticle':
					switch (recordType) {
						case 'event':
							vendorTransformFunc = mParticleEventsToMixpanel(this.vendorOpts);
							break;
						case 'user':
							this.dedupe = true;
							this.deduper = transforms.dedupeRecords(this);
							vendorTransformFunc = mParticleUserToMixpanel(this.vendorOpts);
							break;
						case 'group':
							vendorTransformFunc = mParticleGroupToMixpanel(this.vendorOpts);
							break;
						default:
							vendorTransformFunc = mParticleEventsToMixpanel(this.vendorOpts);
							break;
					}
					break;
				case 'posthog':
					switch (recordType) {
						case 'event':
							vendorTransformFunc = postHogEventsToMp(this.vendorOpts, this.heavyObjects);
							break;
						case 'user':
							this.dedupe = true;
							this.deduper = transforms.dedupeRecords(this);
							vendorTransformFunc = postHogPersonToMpProfile(this.vendorOpts);
							break;
						case 'group':
							throw new Error('posthog does not support groups');
						default:
							vendorTransformFunc = postHogEventsToMp(this.vendorOpts, this.heavyObjects);
							break;
					}
					break;
				case 'june':
					switch (recordType) {
						case 'event':
							vendorTransformFunc = juneEventsToMp(this.vendorOpts);
							break;
						case 'user':
							this.dedupe = true;
							this.deduper = transforms.dedupeRecords(this);
							vendorTransformFunc = juneUserToMp(this.vendorOpts);
							break;
						case 'group':
							vendorTransformFunc = juneGroupToMp(this.vendorOpts);
							break;
						default:
							vendorTransformFunc = juneEventsToMp(this.vendorOpts);
							break;
					}
					break;
				default:
					vendorTransformFunc = noop;
					break;
			}
			this.vendorTransform = vendorTransformFunc;

		}
	}

	report() {
		return Object.assign({}, this);
	}
	store(response, success = true, batch = null) {
		// Store full responses if not in abridged mode
		if (!this.abridged) {
			this.responses.push(response);
		}

		// Always count errors (regardless of abridged mode)
		if (!success) {
			// Extract error message from various response formats
			let errorMessage = "unknown error";

			if (response?.failed_records && Array.isArray(response.failed_records)) {
				// Format 1: failed_records array
				response.failed_records.forEach(failure => {
					const message = failure.message || "unknown error";
					if (!this.errors[message]) this.errors[message] = 0;
					this.errors[message]++;

					// Store bad records if keepBadRecords is true
					if (this.keepBadRecords && batch) {
						if (!this.badRecords[message]) this.badRecords[message] = [];
						// Find the corresponding record in the batch
						const index = failure.index || 0;
						if (batch[index]) {
							this.badRecords[message].push(batch[index]);
						}
					}
				});
			} else if (response?.error) {
				// Format 2: Single error message
				errorMessage = response.error;
				if (!this.errors[errorMessage]) this.errors[errorMessage] = 0;
				this.errors[errorMessage]++;

				// Store all records from batch as bad if keepBadRecords is true
				if (this.keepBadRecords && batch) {
					if (!this.badRecords[errorMessage]) this.badRecords[errorMessage] = [];
					this.badRecords[errorMessage].push(...batch);
				}
			} else if (response?.message) {
				// Format 3: Message field
				errorMessage = response.message;
				if (!this.errors[errorMessage]) this.errors[errorMessage] = 0;
				this.errors[errorMessage]++;

				// Store all records from batch as bad if keepBadRecords is true
				if (this.keepBadRecords && batch) {
					if (!this.badRecords[errorMessage]) this.badRecords[errorMessage] = [];
					this.badRecords[errorMessage].push(...batch);
				}
			} else if (typeof response === 'string') {
				// Format 4: String error
				errorMessage = response;
				if (!this.errors[errorMessage]) this.errors[errorMessage] = 0;
				this.errors[errorMessage]++;

				// Store all records from batch as bad if keepBadRecords is true
				if (this.keepBadRecords && batch) {
					if (!this.badRecords[errorMessage]) this.badRecords[errorMessage] = [];
					this.badRecords[errorMessage].push(...batch);
				}
			} else {
				// Format 5: Unknown error format
				if (!this.errors["unknown error"]) this.errors["unknown error"] = 0;
				this.errors["unknown error"]++;

				// Store all records from batch as bad if keepBadRecords is true
				if (this.keepBadRecords && batch) {
					if (!this.badRecords["unknown error"]) this.badRecords["unknown error"] = [];
					this.badRecords["unknown error"].push(...batch);
				}
			}
		}

		return;



	}

	getVersion() {
		const { version } = require('../package.json');
		if (version) return version;
		if (process.env.npm_package_version) return process.env.npm_package_version;
		return 'unknown';
	}
	resolveProjInfo() {
		// Check if this is an import operation (events, users, groups, lookup tables)
		const isImport = ['event', 'user', 'group', 'table'].includes(this.type);

		// For imports: prefer token if available (as per Mixpanel docs)
		if (isImport && this.token) {
			// Token auth for imports - token as username with empty password
			return `Basic ${Buffer.from(this.token + ':', 'binary').toString('base64')}`;
		}

		// For all operations: service account auth (requires acct + pass + project)
		if (this.acct && this.pass && this.project) {
			return `Basic ${Buffer.from(this.acct + ':' + this.pass, 'binary').toString('base64')}`;
		}

		// Validate: service account auth for exports REQUIRES project_id in the API URL
		// If user has acct + pass but no project, throw early with a clear error
		const exportTypes = ['export', 'profile-export', 'group-export', 'profile-delete',
			'export-import-event', 'export-import-profile'];
		const isExportType = exportTypes.includes(this.type) ||
			(this.type && this.type.includes('export'));
		if (isExportType && this.acct && this.pass && !this.project) {
			throw new Error('Export with service account auth requires project_id. Set MP_PROJECT env var or pass project in credentials.');
		}

		// API secret auth (works for exports and imports)
		if (this.secret) {
			return `Basic ${Buffer.from(this.secret + ':', 'binary').toString('base64')}`;
		}

		// Fallback to token for non-import operations (legacy behavior)
		if (this.token && !isImport) {
			return `Basic ${Buffer.from(this.token + ':', 'binary').toString('base64')}`;
		}

		// Bearer token if provided
		if (this.bearer) {
			return `Bearer ${this.bearer}`;
		}

		// Special case: user/group imports without token might not need auth
		if (this.type === 'user' || this.type === 'group') {
			return ``;
		}

		// Allow empty auth for dry runs and data transformation operations
		if (this.dryRun || this.writeToFile || this.fixData || this.destinationOnly) {
			return '';
		}

		// For exports, we need either secret or service account
		const isExport = this.type && this.type.includes('export');
		if (isExport) {
			console.error('Export operations require either an API secret or service account credentials!', this.authDiagnostics());
			throw new Error('Export operations require either an API secret or service account (acct + pass + project)');
		}

		// Generic error for other cases
		console.error('No valid authentication provided!', this.authDiagnostics());
		throw new Error('No valid authentication method found');
	}

	// Capture a memory sample with bounded collection
	memSamp() {
		const memoryUsage = process.memoryUsage();

		// Implement circular buffer to prevent unbounded growth
		if (this.memorySamples.length >= this.maxMemorySamples) {
			this.memorySamples.shift(); // Remove oldest sample
		}
		this.memorySamples.push(memoryUsage);
		return memoryUsage;
	}

	// Add bounded batch length tracking
	addBatchLength(length) {
		// Implement circular buffer to prevent unbounded growth
		if (this.batchLengths.length >= this.maxBatchLengths) {
			this.batchLengths.shift(); // Remove oldest batch length
		}
		this.batchLengths.push(length);
		this.lastBatchLength = length;
	}

	// Add bad record with memory bounds
	addBadRecord(message, record) {
		if (!this.keepBadRecords) return; // Skip if disabled

		// Limit number of distinct error messages
		const messageKeys = Object.keys(this.badRecords);
		if (!this.badRecords[message] && messageKeys.length >= this.maxBadRecordMessages) {
			// Remove oldest error message if at limit
			const oldestMessage = messageKeys[0];
			delete this.badRecords[oldestMessage];
		}

		// Initialize array for new message
		if (!this.badRecords[message]) {
			this.badRecords[message] = [];
		}

		// Limit records per message
		if (this.badRecords[message].length >= this.maxBadRecordsPerMessage) {
			this.badRecords[message].shift(); // Remove oldest record
		}

		this.badRecords[message].push(record);
	}

	// Compute the average of the collected memorySamples
	memAvg() {
		if (this.memorySamples.length === 0) {
			return process.memoryUsage();

		}

		const sum = this.memorySamples.reduce((acc, curr) => {
			acc.rss += curr.rss;
			acc.heapTotal += curr.heapTotal;
			acc.heapUsed += curr.heapUsed;
			acc.external += curr.external;
			acc.arrayBuffers += curr.arrayBuffers;
			return acc;
		}, {
			rss: 0,
			heapTotal: 0,
			heapUsed: 0,
			external: 0,
			arrayBuffers: 0
		});

		// Calculate the average for each metric
		const averageMemoryUsage = {
			rss: sum.rss / this.memorySamples.length,
			heapTotal: sum.heapTotal / this.memorySamples.length,
			heapUsed: sum.heapUsed / this.memorySamples.length,
			external: sum.external / this.memorySamples.length,
			arrayBuffers: sum.arrayBuffers / this.memorySamples.length
		};

		return averageMemoryUsage;
	}

	// human readable memory usage
	memPretty() {
		const memoryUsage = this.memAvg();
		if (!memoryUsage) {
			return {};
		}
		return u.objMap(memoryUsage, (v) => u.bytesHuman(v));
	}

	// Clear the samples
	memRest() {
		this.samples = [];
	}
	getEps() {
		const duration = (Date.now() - dayjs(this.startTime).valueOf()) / 1000;
		const eps = this.recordsProcessed / duration;
		return u.comma(Math.round(eps));
	}
	getRps() {
		const duration = (Date.now() - dayjs(this.startTime).valueOf()) / 1000;
		if (duration <= 0 || !this.requests) return '0.00';
		const rps = this.requests / duration;
		// Format to 2 decimal places for better precision
		return rps.toFixed(2);
	}
	getMbps() {
		const duration = (Date.now() - dayjs(this.startTime).valueOf()) / 1000;
		const bytesPerSecond = this.bytesProcessed / duration;
		// Use u.bytesHuman to format the rate nicely
		return u.bytesHuman(bytesPerSecond) + '/s';
	}
	/**
	 * What to print when auth setup fails: names of the credential fields that are set, never their values.
	 * (Printing the whole job here used to put secrets, tokens and S3 keys in stderr and Cloud Logging.)
	 * @returns {{ recordType: string, credentialsProvided: string[] }}
	 */
	authDiagnostics() {
		const fields = ['acct', 'pass', 'project', 'secret', 'token', 'bearer', 'secondToken', 'groupKey', 'lookupTableId'];
		// @ts-ignore
		return { recordType: this.recordType, credentialsProvided: fields.filter(f => Boolean(this[f])) };
	}

	/**
	 * summary of the results of an import
	 * @param {boolean} includeResponses - should `errors` and `responses` be included in summary
	 * @returns {import('../index.js').ImportResults} `{success, failed, total, requests, duration}`
	 */
	summary(includeResponses = true) {
		// Stop timer and get report
		this.timer.stop(false);
		const report = this.timer.report(false);
		const delta = report.delta;
		const human = report.human;
		const memoryHuman = this.memPretty();
		const memory = this.memAvg();
		/** @type {import('../index.js').ImportResults} */
		const summary = {
			recordType: this.recordType,

			total: this.recordsProcessed || 0,
			success: this.success || 0,
			failed: this.failed || 0,
			empty: this.empty || 0,
			outOfBounds: this.outOfBounds || 0,
			duplicates: this.duplicates || 0,
			whiteListSkipped: this.whiteListSkipped || 0,
			blackListSkipped: this.blackListSkipped || 0,
			unparsable: this.unparsable || 0,

			startTime: this.startTime,
			endTime: new Date().toISOString(),
			duration: delta || 0,
			durationHuman: human,
			bytes: this.bytesProcessed,
			bytesHuman: u.bytesHuman(this.bytesProcessed),

			requests: this.requests,
			batches: this.batches,
			retries: this.retries,
			rateLimit: this.rateLimited,
			serverErrors: this.serverErrors,
			clientErrors: this.clientErrors,

			stallsDetected: this.stallsDetected || 0,
			resumesAttempted: this.resumesAttempted || 0,
			resumesSucceeded: this.resumesSucceeded || 0,
			filesSkippedMissing: this.filesSkippedMissing || 0,
			bytesResumed: this.bytesResumed || 0,

			version: this.version,
			workers: this.workers,
			memory,
			memoryHuman,
			wasStream: this.wasStream,

			avgBatchLength: u.avg(...this.batchLengths),
			eps: 0,
			rps: 0,
			mbps: 0,
			errors: this.errors,  // Always include errors object
			noise_removed: this.noiseRemoved,
			noise_seen: this.noiseSeen,
			responses: this.responses,  // Include responses (empty if abridged)
			dryRun: this.dryRunResults,
			vendor: this.vendor || "",
			vendorOpts: this.vendorOpts
		};

		// Only include badRecords if keepBadRecords is true
		if (this.keepBadRecords && Object.keys(this.badRecords).length > 0) {
			// @ts-ignore
			summary.badRecords = this.badRecords;
		}

		// identityReplay telemetry (set by the identity-replay stage at _flush)
		if (this.identityReplayStats) summary.identityReplay = this.identityReplayStats;

		// stats
		if (summary.total && summary.duration && summary.requests && summary.bytes) {
			summary.eps = Math.floor(summary.total / summary.duration * 1000);
			summary.rps = summary.duration > 0 ? u.round(summary.requests / summary.duration * 1000, 3) : 0;
			summary.mbps = u.round((summary.bytes / 1e+6) / summary.duration * 1000, 3);
		}

		if (this.file) {
			summary.file = this.file;
		}

		if (this.folder) {
			summary.folder = this.folder;
		}

		if (this.abridged) {
			const includeOnly = [
				"bytes",
				"bytesHuman",
				"duration",
				"durationHuman",
				"dryRun",
				"eps",
				"rateLimit",
				"recordType",
				"requests",
				"success",
				"total",
				"failed",
				"empty",
				"errors",
				"noise_removed",
				"noise_seen",
				"responses",  // Include responses (will be empty array in abridged mode)
				"startTime",
				"endTime",
				// Important skip/filter counts that should always be included
				"duplicates",
				"outOfBounds",
				"whiteListSkipped",
				"blackListSkipped",
				"unparsable",
				// Cloud read resilience telemetry (R4)
				"stallsDetected",
				"resumesAttempted",
				"resumesSucceeded",
				"filesSkippedMissing",
				"bytesResumed",
				// identityReplay telemetry
				"identityReplay"
			];
			for (const key in summary) {
				if (!includeOnly.includes(key)) delete summary[key];
			}
			if (!summary?.dryRun?.length) delete summary.dryRun;
		}

		return summary;
	}
}


/** 
 * helper to parse values passed in from cli
 * @param {string | string[] | import('../index').genericObj | void | any} val - value to parse
 * @param {any} [defaultVal] value if it can't be parsed
 * @return {Object<length,
 *  number>}
 */
function parse(val, defaultVal = []) {
	if (typeof val === 'string') {
		try {
			val = JSON.parse(val);
		}
		catch (firstError) {
			try {
				if (typeof val === 'string') val = JSON.parse(val?.replace(/'/g, '"'));
			}
			catch (secondError) {
				if (this.verbose) console.log(`error parsing tags: ${val}\ntags must be valid JSON`);
				val = defaultVal; //bad json
			}
		}
	}
	return val;
}


// a noop function
function noop(a) { return a; }

// for catching parse errors
function returnEmpty(jobConfig) {
	// eslint-disable-next-line no-unused-vars
	return function (_err, _record, _reviver) {
		jobConfig.unparsable++;
		return {};
	};
}

module.exports = Job;