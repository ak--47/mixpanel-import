// @ts-nocheck
const { Transform } = require('stream');
const { StringDecoder } = require('string_decoder');

// Local copy of stream-json 1.x utils/Utf8Stream (BSD-3-Clause, Eugene Lazutkin).
// stream-json 3.x removed it and is ESM-only, so the JSONL path keeps its own base class
// and never loads stream-json.
class Utf8Stream extends Transform {
	constructor(options) {
		super(Object.assign({}, options, { writableObjectMode: false }));
		this._buffer = '';
	}

	_transform(chunk, encoding, callback) {
		if (typeof chunk == 'string') {
			this._transform = this._transformString;
		} else {
			this._stringDecoder = new StringDecoder();
			this._transform = this._transformBuffer;
		}
		this._transform(chunk, encoding, callback);
	}

	_transformBuffer(chunk, _, callback) {
		this._buffer += this._stringDecoder.write(chunk);
		this._processBuffer(callback);
	}

	_transformString(chunk, _, callback) {
		this._buffer += chunk.toString();
		this._processBuffer(callback);
	}

	_processBuffer(callback) {
		if (this._buffer) {
			this.push(this._buffer, 'utf8');
			this._buffer = '';
		}
		callback(null);
	}

	_flushInput() {
		if (this._stringDecoder) {
			this._buffer += this._stringDecoder.end();
		}
	}

	_flush(callback) {
		this._flushInput();
		this._processBuffer(callback);
	}
}

class JsonlParser extends Utf8Stream {
	static make(options) {
		return new JsonlParser(options);
	}

	static checkedParse(input, reviver, errorIndicator) {
		try {
			return JSON.parse(input, reviver);
		} catch (error) {
			if (typeof errorIndicator == 'function') return errorIndicator(error, input, reviver);
		}
		return errorIndicator;
	}

	constructor(options) {
		super(Object.assign({}, options, { readableObjectMode: true }));
		this._rest = '';
		this._counter = 0;
		this._reviver = options && options.reviver;
		this._errorIndicator = options && options.errorIndicator;
		if (options && options.checkErrors) {
			this._processBuffer = this._checked_processBuffer;
			this._flush = this._checked_flush;
		}
		if (options && 'errorIndicator' in options) {
			this._processBuffer = this._suppressed_processBuffer;
			this._flush = this._suppressed_flush;
		}
	}

	_processBuffer(callback) {
		const lines = this._buffer.split('\n');
		this._rest += lines[0];
		if (lines.length > 1) {
			// @ts-ignore
			this._rest && this.push({ key: this._counter++, value: JSON.parse(this._rest, this._reviver) });
			this._rest = lines.pop();
			for (let i = 1; i < lines.length; ++i) {
				// @ts-ignore
				lines[i] && this.push({ key: this._counter++, value: JSON.parse(lines[i], this._reviver) });
			}
		}
		this._buffer = '';
		callback(null);
	}

	_flush(callback) {
		super._flush(error => {
			if (error) return callback(error);
			if (this._rest) {
				// @ts-ignore
				this.push({ key: this._counter++, value: JSON.parse(this._rest, this._reviver) });
				this._rest = '';
			}
			callback(null);
		});
	}

	_suppressed_processBuffer(callback) {
		const lines = this._buffer.split('\n');
		this._rest += lines[0];
		if (lines.length > 1) {
			if (this._rest) {
				const value = JsonlParser.checkedParse(this._rest, this._reviver, this._errorIndicator);
				// @ts-ignore
				value !== undefined && this.push({ key: this._counter++, value });
			}
			this._rest = lines.pop();
			for (let i = 1; i < lines.length; ++i) {
				if (!lines[i]) continue;
				const value = JsonlParser.checkedParse(lines[i], this._reviver, this._errorIndicator);
				// @ts-ignore
				value !== undefined && this.push({ key: this._counter++, value });
			}
		}
		this._buffer = '';
		callback(null);
	}

	_suppressed_flush(callback) {
		super._flush(error => {
			if (error) return callback(error);
			if (this._rest) {
				const value = JsonlParser.checkedParse(this._rest, this._reviver, this._errorIndicator);
				// @ts-ignore
				value !== undefined && this.push({ key: this._counter++, value });
				this._rest = '';
			}
			callback(null);
		});
	}

	_checked_processBuffer(callback) {
		const lines = this._buffer.split('\n');
		this._rest += lines[0];
		if (lines.length > 1) {
			try {
				// @ts-ignore
				this._rest && this.push({ key: this._counter++, value: JSON.parse(this._rest, this._reviver) });
				this._rest = lines.pop();
				for (let i = 1; i < lines.length; ++i) {
					// @ts-ignore
					lines[i] && this.push({ key: this._counter++, value: JSON.parse(lines[i], this._reviver) });
				}
			} catch (cbErr) {
				this._buffer = '';
				callback(cbErr);
				return;
			}
		}
		this._buffer = '';
		callback(null);
	}

	_checked_flush(callback) {
		super._flush(error => {
			if (error) return callback(error);
			if (this._rest) {
				try {
					// @ts-ignore
					this.push({ key: this._counter++, value: JSON.parse(this._rest, this._reviver) });
				} catch (cbErr) {
					this._rest = '';
					callback(cbErr);
					return;
				}
				this._rest = '';
			}
			callback(null);
		});
	}
}
JsonlParser.parser = JsonlParser.make;
JsonlParser.make.Constructor = JsonlParser;

module.exports = JsonlParser;