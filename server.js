// Card night pool: the app and its live server in one file. Start it with: node server.js
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __commonJS = (cb, mod) => function __require() {
  try {
    return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
  } catch (e) {
    throw mod = 0, e;
  }
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));

// node_modules/ws/lib/constants.js
var require_constants = __commonJS({
  "node_modules/ws/lib/constants.js"(exports2, module2) {
    "use strict";
    var BINARY_TYPES = ["nodebuffer", "arraybuffer", "fragments"];
    var hasBlob = typeof Blob !== "undefined";
    if (hasBlob) BINARY_TYPES.push("blob");
    module2.exports = {
      BINARY_TYPES,
      CLOSE_TIMEOUT: 3e4,
      EMPTY_BUFFER: Buffer.alloc(0),
      GUID: "258EAFA5-E914-47DA-95CA-C5AB0DC85B11",
      hasBlob,
      kForOnEventAttribute: /* @__PURE__ */ Symbol("kIsForOnEventAttribute"),
      kListener: /* @__PURE__ */ Symbol("kListener"),
      kStatusCode: /* @__PURE__ */ Symbol("status-code"),
      kWebSocket: /* @__PURE__ */ Symbol("websocket"),
      NOOP: () => {
      }
    };
  }
});

// node_modules/ws/lib/buffer-util.js
var require_buffer_util = __commonJS({
  "node_modules/ws/lib/buffer-util.js"(exports2, module2) {
    "use strict";
    var { websocketMask, websocketUnmask } = require("http");
    var {
      types: { isAnyArrayBuffer }
    } = require("util");
    var { EMPTY_BUFFER } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    function concat(list, totalLength) {
      if (list.length === 0) return EMPTY_BUFFER;
      if (list.length === 1) return list[0];
      const target = Buffer.allocUnsafe(totalLength);
      let offset = 0;
      for (let i = 0; i < list.length; i++) {
        const buf = list[i];
        target.set(buf, offset);
        offset += buf.length;
      }
      if (offset < totalLength) {
        return new FastBuffer(target.buffer, target.byteOffset, offset);
      }
      return target;
    }
    function concatSlow(list, totalLength) {
      if (list.length === 0) return EMPTY_BUFFER;
      if (list.length === 1) {
        const buf = list[0];
        if (buf.length === buf.buffer.byteLength) return buf;
        const target2 = Buffer.allocUnsafeSlow(buf.length);
        target2.set(buf);
        return target2;
      }
      const target = Buffer.allocUnsafeSlow(totalLength);
      let offset = 0;
      for (let i = 0; i < list.length; i++) {
        const buf = list[i];
        target.set(buf, offset);
        offset += buf.length;
      }
      if (offset < totalLength) {
        return new FastBuffer(target.buffer, target.byteOffset, offset);
      }
      return target;
    }
    function _mask(source, mask, output, offset, length) {
      for (let i = 0; i < length; i++) {
        output[offset + i] = source[i] ^ mask[i & 3];
      }
    }
    function _unmask(buffer, mask) {
      for (let i = 0; i < buffer.length; i++) {
        buffer[i] ^= mask[i & 3];
      }
    }
    function toArrayBuffer(buf) {
      if (buf.length === buf.buffer.byteLength) {
        return buf.buffer;
      }
      return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.length);
    }
    function toBuffer(data) {
      toBuffer.readOnly = true;
      if (Buffer.isBuffer(data)) return data;
      let buf;
      if (isAnyArrayBuffer(data)) {
        buf = new FastBuffer(data);
      } else if (ArrayBuffer.isView(data)) {
        buf = new FastBuffer(data.buffer, data.byteOffset, data.byteLength);
      } else {
        buf = Buffer.from(data);
        toBuffer.readOnly = false;
      }
      return buf;
    }
    module2.exports = {
      concat,
      concatSlow,
      mask: _mask,
      toArrayBuffer,
      toBuffer,
      unmask: _unmask
    };
    if (websocketMask) {
      module2.exports.mask = function(source, mask, output, offset, length) {
        if (length < 24) _mask(source, mask, output, offset, length);
        else websocketMask(source, mask, output, offset, length);
      };
      module2.exports.unmask = function(buffer, mask) {
        if (buffer.length < 24) _unmask(buffer, mask);
        else websocketUnmask(buffer, mask);
      };
    } else if (!process.env.WS_NO_BUFFER_UTIL) {
      try {
        const bufferUtil = require("bufferutil");
        module2.exports.mask = function(source, mask, output, offset, length) {
          if (length < 48) _mask(source, mask, output, offset, length);
          else bufferUtil.mask(source, mask, output, offset, length);
        };
        module2.exports.unmask = function(buffer, mask) {
          if (buffer.length < 32) _unmask(buffer, mask);
          else bufferUtil.unmask(buffer, mask);
        };
      } catch (e) {
      }
    }
  }
});

// node_modules/ws/lib/limiter.js
var require_limiter = __commonJS({
  "node_modules/ws/lib/limiter.js"(exports2, module2) {
    "use strict";
    var kDone = /* @__PURE__ */ Symbol("kDone");
    var kRun = /* @__PURE__ */ Symbol("kRun");
    var Limiter = class {
      /**
       * Creates a new `Limiter`.
       *
       * @param {Number} [concurrency=Infinity] The maximum number of jobs allowed
       *     to run concurrently
       */
      constructor(concurrency) {
        this[kDone] = () => {
          this.pending--;
          this[kRun]();
        };
        this.concurrency = concurrency || Infinity;
        this.jobs = [];
        this.pending = 0;
      }
      /**
       * Adds a job to the queue.
       *
       * @param {Function} job The job to run
       * @public
       */
      add(job) {
        this.jobs.push(job);
        this[kRun]();
      }
      /**
       * Removes a job from the queue and runs it if possible.
       *
       * @private
       */
      [kRun]() {
        if (this.pending === this.concurrency) return;
        if (this.jobs.length) {
          const job = this.jobs.shift();
          this.pending++;
          job(this[kDone]);
        }
      }
    };
    module2.exports = Limiter;
  }
});

// node_modules/ws/lib/permessage-deflate.js
var require_permessage_deflate = __commonJS({
  "node_modules/ws/lib/permessage-deflate.js"(exports2, module2) {
    "use strict";
    var zlib = require("zlib");
    var bufferUtil = require_buffer_util();
    var Limiter = require_limiter();
    var { kStatusCode, NOOP } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    var TRAILER = Buffer.from([0, 0, 255, 255]);
    var kPerMessageDeflate = /* @__PURE__ */ Symbol("permessage-deflate");
    var kTotalLength = /* @__PURE__ */ Symbol("total-length");
    var kCallback = /* @__PURE__ */ Symbol("callback");
    var kBuffers = /* @__PURE__ */ Symbol("buffers");
    var windowBitsRegex = /^(?:[89]|1[0-5])$/;
    var zlibLimiter;
    var PerMessageDeflate2 = class {
      /**
       * Creates a PerMessageDeflate instance.
       *
       * @param {Object} [options] Configuration options
       * @param {(Boolean|Number)} [options.clientMaxWindowBits] Advertise support
       *     for, or request, a custom client window size
       * @param {Boolean} [options.clientNoContextTakeover=false] Advertise/
       *     acknowledge disabling of client context takeover
       * @param {Number} [options.concurrencyLimit=10] The number of concurrent
       *     calls to zlib
       * @param {Boolean} [options.isServer=false] Create the instance in either
       *     server or client mode
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {(Boolean|Number)} [options.serverMaxWindowBits] Request/confirm the
       *     use of a custom server window size
       * @param {Boolean} [options.serverNoContextTakeover=false] Request/accept
       *     disabling of server context takeover
       * @param {Number} [options.threshold=1024] Size (in bytes) below which
       *     messages should not be compressed if context takeover is disabled
       * @param {Object} [options.zlibDeflateOptions] Options to pass to zlib on
       *     deflate
       * @param {Object} [options.zlibInflateOptions] Options to pass to zlib on
       *     inflate
       */
      constructor(options) {
        this._options = options || {};
        this._threshold = this._options.threshold !== void 0 ? this._options.threshold : 1024;
        this._maxPayload = this._options.maxPayload | 0;
        this._isServer = !!this._options.isServer;
        this._deflate = null;
        this._inflate = null;
        this.params = null;
        if (!zlibLimiter) {
          const concurrency = this._options.concurrencyLimit !== void 0 ? this._options.concurrencyLimit : 10;
          zlibLimiter = new Limiter(concurrency);
        }
      }
      /**
       * @type {String}
       */
      static get extensionName() {
        return "permessage-deflate";
      }
      /**
       * Create an extension negotiation offer.
       *
       * @return {Object} Extension parameters
       * @public
       */
      offer() {
        const params = {};
        if (this._options.serverNoContextTakeover) {
          params.server_no_context_takeover = true;
        }
        if (this._options.clientNoContextTakeover) {
          params.client_no_context_takeover = true;
        }
        if (this._options.serverMaxWindowBits) {
          params.server_max_window_bits = this._options.serverMaxWindowBits;
        }
        if (this._options.clientMaxWindowBits) {
          params.client_max_window_bits = this._options.clientMaxWindowBits;
        } else if (this._options.clientMaxWindowBits == null) {
          params.client_max_window_bits = true;
        }
        return params;
      }
      /**
       * Accept an extension negotiation offer/response.
       *
       * @param {Array} configurations The extension negotiation offers/response
       * @return {Object} Accepted configuration
       * @public
       */
      accept(configurations) {
        configurations = this.normalizeParams(configurations);
        this.params = this._isServer ? this.acceptAsServer(configurations) : this.acceptAsClient(configurations);
        return this.params;
      }
      /**
       * Releases all resources used by the extension.
       *
       * @public
       */
      cleanup() {
        if (this._inflate) {
          this._inflate.close();
          this._inflate = null;
        }
        if (this._deflate) {
          const callback = this._deflate[kCallback];
          this._deflate.close();
          this._deflate = null;
          if (callback) {
            callback(
              new Error(
                "The deflate stream was closed while data was being processed"
              )
            );
          }
        }
      }
      /**
       *  Accept an extension negotiation offer.
       *
       * @param {Array} offers The extension negotiation offers
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsServer(offers) {
        const opts = this._options;
        const accepted = offers.find((params) => {
          if (opts.serverNoContextTakeover === false && params.server_no_context_takeover || params.server_max_window_bits && (opts.serverMaxWindowBits === false || typeof opts.serverMaxWindowBits === "number" && opts.serverMaxWindowBits > params.server_max_window_bits) || typeof opts.clientMaxWindowBits === "number" && (typeof params.client_max_window_bits === "number" ? opts.clientMaxWindowBits > params.client_max_window_bits : !params.client_max_window_bits)) {
            return false;
          }
          return true;
        });
        if (!accepted) {
          throw new Error("None of the extension offers can be accepted");
        }
        if (opts.serverNoContextTakeover) {
          accepted.server_no_context_takeover = true;
        }
        if (opts.clientNoContextTakeover) {
          accepted.client_no_context_takeover = true;
        }
        if (typeof opts.serverMaxWindowBits === "number") {
          accepted.server_max_window_bits = opts.serverMaxWindowBits;
        }
        if (typeof opts.clientMaxWindowBits === "number") {
          accepted.client_max_window_bits = opts.clientMaxWindowBits;
        } else if (accepted.client_max_window_bits === true || opts.clientMaxWindowBits === false) {
          delete accepted.client_max_window_bits;
        }
        return accepted;
      }
      /**
       * Accept the extension negotiation response.
       *
       * @param {Array} response The extension negotiation response
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsClient(response) {
        if (response.length > 1) {
          throw new Error("Multiple extension negotiation responses");
        }
        const params = response[0];
        if (!params.client_no_context_takeover) {
          if (this._options.clientNoContextTakeover) {
            params.client_no_context_takeover = true;
          }
        } else if (this._options.clientNoContextTakeover === false) {
          throw new Error('Unexpected parameter "client_no_context_takeover"');
        }
        if (this._options.serverNoContextTakeover && !params.server_no_context_takeover) {
          throw new Error('Missing parameter "server_no_context_takeover"');
        }
        if (!params.client_max_window_bits) {
          if (typeof this._options.clientMaxWindowBits === "number") {
            params.client_max_window_bits = this._options.clientMaxWindowBits;
          }
        } else if (this._options.clientMaxWindowBits === false || typeof this._options.clientMaxWindowBits === "number" && params.client_max_window_bits > this._options.clientMaxWindowBits) {
          throw new Error(
            'Unexpected or invalid parameter "client_max_window_bits"'
          );
        }
        if (typeof this._options.serverMaxWindowBits === "number" && (!params.server_max_window_bits || params.server_max_window_bits > this._options.serverMaxWindowBits)) {
          throw new Error('Missing or invalid parameter "server_max_window_bits"');
        }
        return params;
      }
      /**
       * Normalize parameters.
       *
       * @param {Array} configurations The extension negotiation offers/response
       * @return {Array} The offers/response with normalized parameters
       * @private
       */
      normalizeParams(configurations) {
        configurations.forEach((params) => {
          Object.keys(params).forEach((key) => {
            let value = params[key];
            if (value.length > 1) {
              throw new Error(`Parameter "${key}" must have only a single value`);
            }
            value = value[0];
            if (key === "client_max_window_bits") {
              if (value !== true) {
                if (!windowBitsRegex.test(value)) {
                  throw new TypeError(
                    `Invalid value for parameter "${key}": ${value}`
                  );
                }
                value = +value;
              } else if (!this._isServer) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
            } else if (key === "server_max_window_bits") {
              if (!windowBitsRegex.test(value)) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
              value = +value;
            } else if (key === "client_no_context_takeover" || key === "server_no_context_takeover") {
              if (value !== true) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
            } else {
              throw new Error(`Unknown parameter "${key}"`);
            }
            params[key] = value;
          });
        });
        return configurations;
      }
      /**
       * Decompress data. Concurrency limited.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      decompress(data, fin, callback) {
        zlibLimiter.add((done) => {
          this._decompress(data, fin, (err, result) => {
            done();
            callback(err, result);
          });
        });
      }
      /**
       * Compress data. Concurrency limited.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      compress(data, fin, callback) {
        zlibLimiter.add((done) => {
          this._compress(data, fin, (err, result) => {
            done();
            callback(err, result);
          });
        });
      }
      /**
       * Decompress data.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _decompress(data, fin, callback) {
        const endpoint = this._isServer ? "client" : "server";
        if (!this._inflate) {
          const key = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key] !== "number" ? zlib.Z_DEFAULT_WINDOWBITS : this.params[key];
          this._inflate = zlib.createInflateRaw({
            ...this._options.zlibInflateOptions,
            windowBits
          });
          this._inflate[kPerMessageDeflate] = this;
          this._inflate[kTotalLength] = 0;
          this._inflate[kBuffers] = [];
          this._inflate.on("error", inflateOnError);
          this._inflate.on("data", inflateOnData);
        }
        this._inflate[kCallback] = callback;
        this._inflate.write(data);
        if (fin) this._inflate.write(TRAILER);
        this._inflate.flush(() => {
          if (!this._inflate) {
            return;
          }
          const concat = fin ? bufferUtil.concat : bufferUtil.concatSlow;
          const data2 = concat(this._inflate[kBuffers], this._inflate[kTotalLength]);
          if (this._inflate._readableState.endEmitted) {
            this._inflate.close();
            this._inflate = null;
          } else {
            this._inflate[kTotalLength] = 0;
            this._inflate[kBuffers] = [];
            if (fin && this.params[`${endpoint}_no_context_takeover`]) {
              this._inflate.reset();
            }
          }
          callback(null, data2);
        });
      }
      /**
       * Compress data.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _compress(data, fin, callback) {
        const endpoint = this._isServer ? "server" : "client";
        if (!this._deflate) {
          const key = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key] !== "number" ? zlib.Z_DEFAULT_WINDOWBITS : this.params[key];
          this._deflate = zlib.createDeflateRaw({
            ...this._options.zlibDeflateOptions,
            windowBits
          });
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          this._deflate.on("data", deflateOnData);
        }
        this._deflate[kCallback] = callback;
        this._deflate.write(data);
        this._deflate.flush(zlib.Z_SYNC_FLUSH, () => {
          if (!this._deflate) {
            return;
          }
          let data2 = bufferUtil.concat(
            this._deflate[kBuffers],
            this._deflate[kTotalLength]
          );
          if (fin) {
            data2 = new FastBuffer(data2.buffer, data2.byteOffset, data2.length - 4);
          }
          this._deflate[kCallback] = null;
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          if (fin && this.params[`${endpoint}_no_context_takeover`]) {
            this._deflate.reset();
          }
          callback(null, data2);
        });
      }
    };
    module2.exports = PerMessageDeflate2;
    function deflateOnData(chunk) {
      this[kBuffers].push(chunk);
      this[kTotalLength] += chunk.length;
    }
    function inflateOnData(chunk) {
      this[kTotalLength] += chunk.length;
      if (this[kPerMessageDeflate]._maxPayload < 1 || this[kTotalLength] <= this[kPerMessageDeflate]._maxPayload) {
        this[kBuffers].push(chunk);
        return;
      }
      this.removeListener("data", inflateOnData);
      this.removeListener("error", inflateOnError);
      this.on("error", NOOP);
      this.close();
      this[kPerMessageDeflate]._inflate = null;
      const err = new RangeError("Max payload size exceeded");
      err.code = "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH";
      err[kStatusCode] = 1009;
      this[kCallback](err);
    }
    function inflateOnError(err) {
      this[kPerMessageDeflate]._inflate = null;
      err[kStatusCode] = 1007;
      this[kCallback](err);
    }
  }
});

// node_modules/ws/lib/validation.js
var require_validation = __commonJS({
  "node_modules/ws/lib/validation.js"(exports2, module2) {
    "use strict";
    var { isUtf8 } = require("buffer");
    var { hasBlob } = require_constants();
    var tokenChars = [
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 0 - 15
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 16 - 31
      0,
      1,
      0,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      1,
      1,
      0,
      1,
      1,
      0,
      // 32 - 47
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      0,
      0,
      0,
      // 48 - 63
      0,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 64 - 79
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      1,
      1,
      // 80 - 95
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 96 - 111
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      1,
      0,
      1,
      0
      // 112 - 127
    ];
    function isValidStatusCode(code) {
      return code >= 1e3 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006 || code >= 3e3 && code <= 4999;
    }
    function _isValidUTF8(buf) {
      const len = buf.length;
      let i = 0;
      while (i < len) {
        if ((buf[i] & 128) === 0) {
          i++;
        } else if ((buf[i] & 224) === 192) {
          if (i + 1 === len || (buf[i + 1] & 192) !== 128 || (buf[i] & 254) === 192) {
            return false;
          }
          i += 2;
        } else if ((buf[i] & 240) === 224) {
          if (i + 2 >= len || (buf[i + 1] & 192) !== 128 || (buf[i + 2] & 192) !== 128 || buf[i] === 224 && (buf[i + 1] & 224) === 128 || // Overlong
          buf[i] === 237 && (buf[i + 1] & 224) === 160) {
            return false;
          }
          i += 3;
        } else if ((buf[i] & 248) === 240) {
          if (i + 3 >= len || (buf[i + 1] & 192) !== 128 || (buf[i + 2] & 192) !== 128 || (buf[i + 3] & 192) !== 128 || buf[i] === 240 && (buf[i + 1] & 240) === 128 || // Overlong
          buf[i] === 244 && buf[i + 1] > 143 || buf[i] > 244) {
            return false;
          }
          i += 4;
        } else {
          return false;
        }
      }
      return true;
    }
    function isBlob(value) {
      return hasBlob && typeof value === "object" && typeof value.arrayBuffer === "function" && typeof value.type === "string" && typeof value.stream === "function" && (value[Symbol.toStringTag] === "Blob" || value[Symbol.toStringTag] === "File");
    }
    module2.exports = {
      isBlob,
      isValidStatusCode,
      isValidUTF8: _isValidUTF8,
      tokenChars
    };
    if (isUtf8) {
      module2.exports.isValidUTF8 = function(buf) {
        return buf.length < 24 ? _isValidUTF8(buf) : isUtf8(buf);
      };
    } else if (!process.env.WS_NO_UTF_8_VALIDATE) {
      try {
        const isValidUTF8 = require("utf-8-validate");
        module2.exports.isValidUTF8 = function(buf) {
          return buf.length < 32 ? _isValidUTF8(buf) : isValidUTF8(buf);
        };
      } catch (e) {
      }
    }
  }
});

// node_modules/ws/lib/receiver.js
var require_receiver = __commonJS({
  "node_modules/ws/lib/receiver.js"(exports2, module2) {
    "use strict";
    var { Writable } = require("stream");
    var PerMessageDeflate2 = require_permessage_deflate();
    var {
      BINARY_TYPES,
      EMPTY_BUFFER,
      kStatusCode,
      kWebSocket
    } = require_constants();
    var { concat, toArrayBuffer, unmask } = require_buffer_util();
    var { isValidStatusCode, isValidUTF8 } = require_validation();
    var FastBuffer = Buffer[Symbol.species];
    var GET_INFO = 0;
    var GET_PAYLOAD_LENGTH_16 = 1;
    var GET_PAYLOAD_LENGTH_64 = 2;
    var GET_MASK = 3;
    var GET_DATA = 4;
    var INFLATING = 5;
    var DEFER_EVENT = 6;
    var Receiver2 = class extends Writable {
      /**
       * Creates a Receiver instance.
       *
       * @param {Object} [options] Options object
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {String} [options.binaryType=nodebuffer] The type for binary data
       * @param {Object} [options.extensions] An object containing the negotiated
       *     extensions
       * @param {Boolean} [options.isServer=false] Specifies whether to operate in
       *     client or server mode
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       */
      constructor(options = {}) {
        super();
        this._allowSynchronousEvents = options.allowSynchronousEvents !== void 0 ? options.allowSynchronousEvents : true;
        this._binaryType = options.binaryType || BINARY_TYPES[0];
        this._extensions = options.extensions || {};
        this._isServer = !!options.isServer;
        this._maxBufferedChunks = options.maxBufferedChunks | 0;
        this._maxFragments = options.maxFragments | 0;
        this._maxPayload = options.maxPayload | 0;
        this._skipUTF8Validation = !!options.skipUTF8Validation;
        this[kWebSocket] = void 0;
        this._bufferedBytes = 0;
        this._buffers = [];
        this._headIndex = 0;
        this._compressed = false;
        this._payloadLength = 0;
        this._mask = void 0;
        this._fragmented = 0;
        this._masked = false;
        this._fin = false;
        this._opcode = 0;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._numFragments = 0;
        this._fragments = [];
        this._errored = false;
        this._loop = false;
        this._state = GET_INFO;
      }
      /**
       * Implements `Writable.prototype._write()`.
       *
       * @param {Buffer} chunk The chunk of data to write
       * @param {String} encoding The character encoding of `chunk`
       * @param {Function} cb Callback
       * @private
       */
      _write(chunk, encoding, cb) {
        if (this._errored || this._opcode === 8 && this._state === GET_INFO) {
          cb();
          return;
        }
        if (this._maxBufferedChunks > 0 && this._buffers.length >= this._maxBufferedChunks) {
          cb(
            this.createError(
              RangeError,
              "Too many buffered chunks",
              false,
              1008,
              "WS_ERR_TOO_MANY_BUFFERED_PARTS"
            )
          );
          return;
        }
        this._bufferedBytes += chunk.length;
        this._buffers.push(chunk);
        this.startLoop(cb);
      }
      /**
       * Consumes `n` bytes from the buffered data.
       *
       * @param {Number} n The number of bytes to consume
       * @return {Buffer} The consumed bytes
       * @private
       */
      consume(n) {
        this._bufferedBytes -= n;
        const head = this._buffers[this._headIndex];
        if (n === head.length) {
          this._headIndex++;
          if (!this._fin && !this._compressed && this._state === GET_DATA && head.length !== head.buffer.byteLength) {
            const dst2 = Buffer.allocUnsafeSlow(n);
            dst2.set(head);
            return dst2;
          }
          return head;
        }
        if (n < head.length) {
          this._buffers[this._headIndex] = new FastBuffer(
            head.buffer,
            head.byteOffset + n,
            head.length - n
          );
          if (!this._fin && !this._compressed && this._state === GET_DATA) {
            const dst2 = Buffer.allocUnsafeSlow(n);
            dst2.set(new Uint8Array(head.buffer, head.byteOffset, n));
            return dst2;
          }
          return new FastBuffer(head.buffer, head.byteOffset, n);
        }
        let dst;
        if (!this._fin && !this._compressed && this._state === GET_DATA) {
          dst = Buffer.allocUnsafeSlow(n);
        } else {
          dst = Buffer.allocUnsafe(n);
        }
        do {
          const buf = this._buffers[this._headIndex];
          const offset = dst.length - n;
          if (n >= buf.length) {
            dst.set(buf, offset);
            this._headIndex++;
          } else {
            dst.set(new Uint8Array(buf.buffer, buf.byteOffset, n), offset);
            this._buffers[this._headIndex] = new FastBuffer(
              buf.buffer,
              buf.byteOffset + n,
              buf.length - n
            );
          }
          n -= buf.length;
        } while (n > 0);
        return dst;
      }
      /**
       * Flushes already consumed buffers.
       *
       * @private
       */
      flushConsumedBuffers() {
        if (this._headIndex === 0) return;
        this._buffers.splice(0, this._headIndex);
        this._headIndex = 0;
      }
      /**
       * Starts the parsing loop.
       *
       * @param {Function} cb Callback
       * @private
       */
      startLoop(cb) {
        this._loop = true;
        do {
          switch (this._state) {
            case GET_INFO:
              this.getInfo(cb);
              break;
            case GET_PAYLOAD_LENGTH_16:
              this.getPayloadLength16(cb);
              break;
            case GET_PAYLOAD_LENGTH_64:
              this.getPayloadLength64(cb);
              break;
            case GET_MASK:
              this.getMask();
              break;
            case GET_DATA:
              this.getData(cb);
              break;
            case INFLATING:
            case DEFER_EVENT:
              this.flushConsumedBuffers();
              this._loop = false;
              return;
          }
        } while (this._loop);
        this.flushConsumedBuffers();
        if (!this._errored) cb();
      }
      /**
       * Reads the first two bytes of a frame.
       *
       * @param {Function} cb Callback
       * @private
       */
      getInfo(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        let buf = this._buffers[this._headIndex];
        if (buf.length > 2) {
          this._bufferedBytes -= 2;
          this._buffers[this._headIndex] = new FastBuffer(
            buf.buffer,
            buf.byteOffset + 2,
            buf.length - 2
          );
        } else {
          buf = this.consume(2);
        }
        if ((buf[0] & 48) !== 0) {
          const error = this.createError(
            RangeError,
            "RSV2 and RSV3 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_2_3"
          );
          cb(error);
          return;
        }
        const compressed = (buf[0] & 64) === 64;
        if (compressed && !this._extensions[PerMessageDeflate2.extensionName]) {
          const error = this.createError(
            RangeError,
            "RSV1 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_1"
          );
          cb(error);
          return;
        }
        this._fin = (buf[0] & 128) === 128;
        this._opcode = buf[0] & 15;
        this._payloadLength = buf[1] & 127;
        if (this._opcode === 0) {
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (!this._fragmented) {
            const error = this.createError(
              RangeError,
              "invalid opcode 0",
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._opcode = this._fragmented;
        } else if (this._opcode === 1 || this._opcode === 2) {
          if (this._fragmented) {
            const error = this.createError(
              RangeError,
              `invalid opcode ${this._opcode}`,
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._compressed = compressed;
        } else if (this._opcode > 7 && this._opcode < 11) {
          if (!this._fin) {
            const error = this.createError(
              RangeError,
              "FIN must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_FIN"
            );
            cb(error);
            return;
          }
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (this._payloadLength > 125 || this._opcode === 8 && this._payloadLength === 1) {
            const error = this.createError(
              RangeError,
              `invalid payload length ${this._payloadLength}`,
              true,
              1002,
              "WS_ERR_INVALID_CONTROL_PAYLOAD_LENGTH"
            );
            cb(error);
            return;
          }
        } else {
          const error = this.createError(
            RangeError,
            `invalid opcode ${this._opcode}`,
            true,
            1002,
            "WS_ERR_INVALID_OPCODE"
          );
          cb(error);
          return;
        }
        if (!this._fin && !this._fragmented) this._fragmented = this._opcode;
        this._masked = (buf[1] & 128) === 128;
        if (this._isServer) {
          if (!this._masked) {
            const error = this.createError(
              RangeError,
              "MASK must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_MASK"
            );
            cb(error);
            return;
          }
        } else if (this._masked) {
          const error = this.createError(
            RangeError,
            "MASK must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_MASK"
          );
          cb(error);
          return;
        }
        if (this._payloadLength === 126) this._state = GET_PAYLOAD_LENGTH_16;
        else if (this._payloadLength === 127) this._state = GET_PAYLOAD_LENGTH_64;
        else this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+16).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength16(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        this._payloadLength = this.consume(2).readUInt16BE(0);
        this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+64).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength64(cb) {
        if (this._bufferedBytes < 8) {
          this._loop = false;
          return;
        }
        const buf = this.consume(8);
        const num = buf.readUInt32BE(0);
        if (num > Math.pow(2, 53 - 32) - 1) {
          const error = this.createError(
            RangeError,
            "Unsupported WebSocket frame: payload length > 2^53 - 1",
            false,
            1009,
            "WS_ERR_UNSUPPORTED_DATA_PAYLOAD_LENGTH"
          );
          cb(error);
          return;
        }
        this._payloadLength = num * Math.pow(2, 32) + buf.readUInt32BE(4);
        this.haveLength(cb);
      }
      /**
       * Payload length has been read.
       *
       * @param {Function} cb Callback
       * @private
       */
      haveLength(cb) {
        if (this._payloadLength && this._opcode < 8) {
          this._totalPayloadLength += this._payloadLength;
          if (this._totalPayloadLength > this._maxPayload && this._maxPayload > 0) {
            const error = this.createError(
              RangeError,
              "Max payload size exceeded",
              false,
              1009,
              "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
            );
            cb(error);
            return;
          }
        }
        if (this._masked) this._state = GET_MASK;
        else this._state = GET_DATA;
      }
      /**
       * Reads mask bytes.
       *
       * @private
       */
      getMask() {
        if (this._bufferedBytes < 4) {
          this._loop = false;
          return;
        }
        this._mask = this.consume(4);
        this._state = GET_DATA;
      }
      /**
       * Reads data bytes.
       *
       * @param {Function} cb Callback
       * @private
       */
      getData(cb) {
        let data = EMPTY_BUFFER;
        if (this._payloadLength) {
          if (this._bufferedBytes < this._payloadLength) {
            this._loop = false;
            return;
          }
          data = this.consume(this._payloadLength);
          if (this._masked && (this._mask[0] | this._mask[1] | this._mask[2] | this._mask[3]) !== 0) {
            unmask(data, this._mask);
          }
        }
        this._mask = void 0;
        if (this._opcode > 7) {
          this.controlMessage(data, cb);
          return;
        }
        if (this._maxFragments > 0 && ++this._numFragments > this._maxFragments) {
          const error = this.createError(
            RangeError,
            "Too many message fragments",
            false,
            1008,
            "WS_ERR_TOO_MANY_BUFFERED_PARTS"
          );
          cb(error);
          return;
        }
        if (this._compressed) {
          this._state = INFLATING;
          this.decompress(data, cb);
          return;
        }
        if (data.length) {
          this._messageLength = this._totalPayloadLength;
          this._fragments.push(data);
        }
        this.dataMessage(cb);
      }
      /**
       * Decompresses data.
       *
       * @param {Buffer} data Compressed data
       * @param {Function} cb Callback
       * @private
       */
      decompress(data, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        perMessageDeflate.decompress(data, this._fin, (err, buf) => {
          if (err) return cb(err);
          if (buf.length) {
            this._messageLength += buf.length;
            if (this._messageLength > this._maxPayload && this._maxPayload > 0) {
              const error = this.createError(
                RangeError,
                "Max payload size exceeded",
                false,
                1009,
                "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
              );
              cb(error);
              return;
            }
            this._fragments.push(buf);
          }
          this.dataMessage(cb);
          if (this._state === GET_INFO) this.startLoop(cb);
        });
      }
      /**
       * Handles a data message.
       *
       * @param {Function} cb Callback
       * @private
       */
      dataMessage(cb) {
        if (!this._fin) {
          this._state = GET_INFO;
          return;
        }
        const messageLength = this._messageLength;
        const fragments = this._fragments;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._fragmented = 0;
        this._numFragments = 0;
        this._fragments = [];
        if (this._opcode === 2) {
          let data;
          if (this._binaryType === "nodebuffer") {
            data = concat(fragments, messageLength);
          } else if (this._binaryType === "arraybuffer") {
            data = toArrayBuffer(concat(fragments, messageLength));
          } else if (this._binaryType === "blob") {
            data = new Blob(fragments);
          } else {
            data = fragments;
          }
          if (this._allowSynchronousEvents) {
            this.emit("message", data, true);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", data, true);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        } else {
          const buf = concat(fragments, messageLength);
          if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
            const error = this.createError(
              Error,
              "invalid UTF-8 sequence",
              true,
              1007,
              "WS_ERR_INVALID_UTF8"
            );
            cb(error);
            return;
          }
          if (this._state === INFLATING || this._allowSynchronousEvents) {
            this.emit("message", buf, false);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", buf, false);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        }
      }
      /**
       * Handles a control message.
       *
       * @param {Buffer} data Data to handle
       * @return {(Error|RangeError|undefined)} A possible error
       * @private
       */
      controlMessage(data, cb) {
        if (this._opcode === 8) {
          if (data.length === 0) {
            this._loop = false;
            this.emit("conclude", 1005, EMPTY_BUFFER);
            this.end();
          } else {
            const code = data.readUInt16BE(0);
            if (!isValidStatusCode(code)) {
              const error = this.createError(
                RangeError,
                `invalid status code ${code}`,
                true,
                1002,
                "WS_ERR_INVALID_CLOSE_CODE"
              );
              cb(error);
              return;
            }
            const buf = new FastBuffer(
              data.buffer,
              data.byteOffset + 2,
              data.length - 2
            );
            if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
              const error = this.createError(
                Error,
                "invalid UTF-8 sequence",
                true,
                1007,
                "WS_ERR_INVALID_UTF8"
              );
              cb(error);
              return;
            }
            this._loop = false;
            this.emit("conclude", code, buf);
            this.end();
          }
          this._state = GET_INFO;
          return;
        }
        if (this._allowSynchronousEvents) {
          this.emit(this._opcode === 9 ? "ping" : "pong", data);
          this._state = GET_INFO;
        } else {
          this._state = DEFER_EVENT;
          setImmediate(() => {
            this.emit(this._opcode === 9 ? "ping" : "pong", data);
            this._state = GET_INFO;
            this.startLoop(cb);
          });
        }
      }
      /**
       * Builds an error object.
       *
       * @param {function(new:Error|RangeError)} ErrorCtor The error constructor
       * @param {String} message The error message
       * @param {Boolean} prefix Specifies whether or not to add a default prefix to
       *     `message`
       * @param {Number} statusCode The status code
       * @param {String} errorCode The exposed error code
       * @return {(Error|RangeError)} The error
       * @private
       */
      createError(ErrorCtor, message, prefix, statusCode, errorCode) {
        this._loop = false;
        this._errored = true;
        const err = new ErrorCtor(
          prefix ? `Invalid WebSocket frame: ${message}` : message
        );
        Error.captureStackTrace(err, this.createError);
        err.code = errorCode;
        err[kStatusCode] = statusCode;
        return err;
      }
    };
    module2.exports = Receiver2;
  }
});

// node_modules/ws/lib/sender.js
var require_sender = __commonJS({
  "node_modules/ws/lib/sender.js"(exports2, module2) {
    "use strict";
    var { Duplex } = require("stream");
    var { randomFillSync } = require("crypto");
    var {
      types: { isUint8Array }
    } = require("util");
    var PerMessageDeflate2 = require_permessage_deflate();
    var { EMPTY_BUFFER, kWebSocket, NOOP } = require_constants();
    var { isBlob, isValidStatusCode } = require_validation();
    var { mask: applyMask, toBuffer } = require_buffer_util();
    var kByteLength = /* @__PURE__ */ Symbol("kByteLength");
    var maskBuffer = Buffer.alloc(4);
    var RANDOM_POOL_SIZE = 8 * 1024;
    var randomPool;
    var randomPoolPointer = RANDOM_POOL_SIZE;
    var DEFAULT = 0;
    var DEFLATING = 1;
    var GET_BLOB_DATA = 2;
    var Sender2 = class _Sender {
      /**
       * Creates a Sender instance.
       *
       * @param {Duplex} socket The connection socket
       * @param {Object} [extensions] An object containing the negotiated extensions
       * @param {Function} [generateMask] The function used to generate the masking
       *     key
       */
      constructor(socket, extensions, generateMask) {
        this._extensions = extensions || {};
        if (generateMask) {
          this._generateMask = generateMask;
          this._maskBuffer = Buffer.alloc(4);
        }
        this._socket = socket;
        this._firstFragment = true;
        this._compress = false;
        this._bufferedBytes = 0;
        this._queue = [];
        this._state = DEFAULT;
        this.onerror = NOOP;
        this[kWebSocket] = void 0;
      }
      /**
       * Frames a piece of data according to the HyBi WebSocket protocol.
       *
       * @param {(Buffer|String)} data The data to frame
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @return {(Buffer|String)[]} The framed data
       * @public
       */
      static frame(data, options) {
        let mask;
        let merge = false;
        let offset = 2;
        let skipMasking = false;
        if (options.mask) {
          mask = options.maskBuffer || maskBuffer;
          if (options.generateMask) {
            options.generateMask(mask);
          } else {
            if (randomPoolPointer === RANDOM_POOL_SIZE) {
              if (randomPool === void 0) {
                randomPool = Buffer.alloc(RANDOM_POOL_SIZE);
              }
              randomFillSync(randomPool, 0, RANDOM_POOL_SIZE);
              randomPoolPointer = 0;
            }
            mask[0] = randomPool[randomPoolPointer++];
            mask[1] = randomPool[randomPoolPointer++];
            mask[2] = randomPool[randomPoolPointer++];
            mask[3] = randomPool[randomPoolPointer++];
          }
          skipMasking = (mask[0] | mask[1] | mask[2] | mask[3]) === 0;
          offset = 6;
        }
        let dataLength;
        if (typeof data === "string") {
          if ((!options.mask || skipMasking) && options[kByteLength] !== void 0) {
            dataLength = options[kByteLength];
          } else {
            data = Buffer.from(data);
            dataLength = data.length;
          }
        } else {
          dataLength = data.length;
          merge = options.mask && options.readOnly && !skipMasking;
        }
        let payloadLength = dataLength;
        if (dataLength >= 65536) {
          offset += 8;
          payloadLength = 127;
        } else if (dataLength > 125) {
          offset += 2;
          payloadLength = 126;
        }
        const target = Buffer.allocUnsafe(merge ? dataLength + offset : offset);
        target[0] = options.fin ? options.opcode | 128 : options.opcode;
        if (options.rsv1) target[0] |= 64;
        target[1] = payloadLength;
        if (payloadLength === 126) {
          target.writeUInt16BE(dataLength, 2);
        } else if (payloadLength === 127) {
          target[2] = target[3] = 0;
          target.writeUIntBE(dataLength, 4, 6);
        }
        if (!options.mask) {
          return dataLength ? [target, data] : [target];
        }
        target[1] |= 128;
        target[offset - 4] = mask[0];
        target[offset - 3] = mask[1];
        target[offset - 2] = mask[2];
        target[offset - 1] = mask[3];
        if (!dataLength) return [target];
        if (skipMasking) return [target, data];
        if (merge) {
          applyMask(data, mask, target, offset, dataLength);
          return [target];
        }
        applyMask(data, mask, data, 0, dataLength);
        return [target, data];
      }
      /**
       * Sends a close message to the other peer.
       *
       * @param {Number} [code] The status code component of the body
       * @param {(String|Buffer)} [data] The message component of the body
       * @param {Boolean} [mask=false] Specifies whether or not to mask the message
       * @param {Function} [cb] Callback
       * @public
       */
      close(code, data, mask, cb) {
        let buf;
        if (code === void 0) {
          buf = EMPTY_BUFFER;
        } else if (typeof code !== "number" || !isValidStatusCode(code)) {
          throw new TypeError("First argument must be a valid error code number");
        } else if (data === void 0 || !data.length) {
          buf = Buffer.allocUnsafe(2);
          buf.writeUInt16BE(code, 0);
        } else {
          const length = Buffer.byteLength(data);
          if (length > 123) {
            throw new RangeError("The message must not be greater than 123 bytes");
          }
          buf = Buffer.allocUnsafe(2 + length);
          buf.writeUInt16BE(code, 0);
          if (typeof data === "string") {
            buf.write(data, 2);
          } else if (isUint8Array(data)) {
            buf.set(data, 2);
          } else {
            throw new TypeError("Second argument must be a string or a Uint8Array");
          }
        }
        const options = {
          [kByteLength]: buf.length,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 8,
          readOnly: false,
          rsv1: false
        };
        if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, buf, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(buf, options), cb);
        }
      }
      /**
       * Sends a ping message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      ping(data, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 9,
          readOnly,
          rsv1: false
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, false, options, cb]);
          } else {
            this.getBlobData(data, false, options, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(data, options), cb);
        }
      }
      /**
       * Sends a pong message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      pong(data, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 10,
          readOnly,
          rsv1: false
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, false, options, cb]);
          } else {
            this.getBlobData(data, false, options, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(data, options), cb);
        }
      }
      /**
       * Sends a data message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Object} options Options object
       * @param {Boolean} [options.binary=false] Specifies whether `data` is binary
       *     or text
       * @param {Boolean} [options.compress=false] Specifies whether or not to
       *     compress `data`
       * @param {Boolean} [options.fin=false] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Function} [cb] Callback
       * @public
       */
      send(data, options, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        let opcode = options.binary ? 2 : 1;
        let rsv1 = options.compress;
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (this._firstFragment) {
          this._firstFragment = false;
          if (rsv1 && perMessageDeflate && perMessageDeflate.params[perMessageDeflate._isServer ? "server_no_context_takeover" : "client_no_context_takeover"]) {
            rsv1 = byteLength >= perMessageDeflate._threshold;
          }
          this._compress = rsv1;
        } else {
          rsv1 = false;
          opcode = 0;
        }
        if (options.fin) this._firstFragment = true;
        const opts = {
          [kByteLength]: byteLength,
          fin: options.fin,
          generateMask: this._generateMask,
          mask: options.mask,
          maskBuffer: this._maskBuffer,
          opcode,
          readOnly,
          rsv1
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, this._compress, opts, cb]);
          } else {
            this.getBlobData(data, this._compress, opts, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, this._compress, opts, cb]);
        } else {
          this.dispatch(data, this._compress, opts, cb);
        }
      }
      /**
       * Gets the contents of a blob as binary data.
       *
       * @param {Blob} blob The blob
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     the data
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      getBlobData(blob, compress, options, cb) {
        this._bufferedBytes += options[kByteLength];
        this._state = GET_BLOB_DATA;
        blob.arrayBuffer().then((arrayBuffer) => {
          if (this._socket.destroyed) {
            const err = new Error(
              "The socket was closed while the blob was being read"
            );
            process.nextTick(callCallbacks, this, err, cb);
            return;
          }
          this._bufferedBytes -= options[kByteLength];
          const data = toBuffer(arrayBuffer);
          if (!compress) {
            this._state = DEFAULT;
            this.sendFrame(_Sender.frame(data, options), cb);
            this.dequeue();
          } else {
            this.dispatch(data, compress, options, cb);
          }
        }).catch((err) => {
          process.nextTick(onError, this, err, cb);
        });
      }
      /**
       * Dispatches a message.
       *
       * @param {(Buffer|String)} data The message to send
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     `data`
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      dispatch(data, compress, options, cb) {
        if (!compress) {
          this.sendFrame(_Sender.frame(data, options), cb);
          return;
        }
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        this._bufferedBytes += options[kByteLength];
        this._state = DEFLATING;
        perMessageDeflate.compress(data, options.fin, (_, buf) => {
          if (this._socket.destroyed) {
            const err = new Error(
              "The socket was closed while data was being compressed"
            );
            callCallbacks(this, err, cb);
            return;
          }
          this._bufferedBytes -= options[kByteLength];
          this._state = DEFAULT;
          options.readOnly = false;
          this.sendFrame(_Sender.frame(buf, options), cb);
          this.dequeue();
        });
      }
      /**
       * Executes queued send operations.
       *
       * @private
       */
      dequeue() {
        while (this._state === DEFAULT && this._queue.length) {
          const params = this._queue.shift();
          this._bufferedBytes -= params[3][kByteLength];
          Reflect.apply(params[0], this, params.slice(1));
        }
      }
      /**
       * Enqueues a send operation.
       *
       * @param {Array} params Send operation parameters.
       * @private
       */
      enqueue(params) {
        this._bufferedBytes += params[3][kByteLength];
        this._queue.push(params);
      }
      /**
       * Sends a frame.
       *
       * @param {(Buffer | String)[]} list The frame to send
       * @param {Function} [cb] Callback
       * @private
       */
      sendFrame(list, cb) {
        if (list.length === 2) {
          this._socket.cork();
          this._socket.write(list[0]);
          this._socket.write(list[1], cb);
          this._socket.uncork();
        } else {
          this._socket.write(list[0], cb);
        }
      }
    };
    module2.exports = Sender2;
    function callCallbacks(sender, err, cb) {
      if (typeof cb === "function") cb(err);
      for (let i = 0; i < sender._queue.length; i++) {
        const params = sender._queue[i];
        const callback = params[params.length - 1];
        if (typeof callback === "function") callback(err);
      }
    }
    function onError(sender, err, cb) {
      callCallbacks(sender, err, cb);
      sender.onerror(err);
    }
  }
});

// node_modules/ws/lib/event-target.js
var require_event_target = __commonJS({
  "node_modules/ws/lib/event-target.js"(exports2, module2) {
    "use strict";
    var { kForOnEventAttribute, kListener } = require_constants();
    var kCode = /* @__PURE__ */ Symbol("kCode");
    var kData = /* @__PURE__ */ Symbol("kData");
    var kError = /* @__PURE__ */ Symbol("kError");
    var kMessage = /* @__PURE__ */ Symbol("kMessage");
    var kReason = /* @__PURE__ */ Symbol("kReason");
    var kTarget = /* @__PURE__ */ Symbol("kTarget");
    var kType = /* @__PURE__ */ Symbol("kType");
    var kWasClean = /* @__PURE__ */ Symbol("kWasClean");
    var Event = class {
      /**
       * Create a new `Event`.
       *
       * @param {String} type The name of the event
       * @throws {TypeError} If the `type` argument is not specified
       */
      constructor(type) {
        this[kTarget] = null;
        this[kType] = type;
      }
      /**
       * @type {*}
       */
      get target() {
        return this[kTarget];
      }
      /**
       * @type {String}
       */
      get type() {
        return this[kType];
      }
    };
    Object.defineProperty(Event.prototype, "target", { enumerable: true });
    Object.defineProperty(Event.prototype, "type", { enumerable: true });
    var CloseEvent = class extends Event {
      /**
       * Create a new `CloseEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {Number} [options.code=0] The status code explaining why the
       *     connection was closed
       * @param {String} [options.reason=''] A human-readable string explaining why
       *     the connection was closed
       * @param {Boolean} [options.wasClean=false] Indicates whether or not the
       *     connection was cleanly closed
       */
      constructor(type, options = {}) {
        super(type);
        this[kCode] = options.code === void 0 ? 0 : options.code;
        this[kReason] = options.reason === void 0 ? "" : options.reason;
        this[kWasClean] = options.wasClean === void 0 ? false : options.wasClean;
      }
      /**
       * @type {Number}
       */
      get code() {
        return this[kCode];
      }
      /**
       * @type {String}
       */
      get reason() {
        return this[kReason];
      }
      /**
       * @type {Boolean}
       */
      get wasClean() {
        return this[kWasClean];
      }
    };
    Object.defineProperty(CloseEvent.prototype, "code", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "reason", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "wasClean", { enumerable: true });
    var ErrorEvent = class extends Event {
      /**
       * Create a new `ErrorEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.error=null] The error that generated this event
       * @param {String} [options.message=''] The error message
       */
      constructor(type, options = {}) {
        super(type);
        this[kError] = options.error === void 0 ? null : options.error;
        this[kMessage] = options.message === void 0 ? "" : options.message;
      }
      /**
       * @type {*}
       */
      get error() {
        return this[kError];
      }
      /**
       * @type {String}
       */
      get message() {
        return this[kMessage];
      }
    };
    Object.defineProperty(ErrorEvent.prototype, "error", { enumerable: true });
    Object.defineProperty(ErrorEvent.prototype, "message", { enumerable: true });
    var MessageEvent = class extends Event {
      /**
       * Create a new `MessageEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.data=null] The message content
       */
      constructor(type, options = {}) {
        super(type);
        this[kData] = options.data === void 0 ? null : options.data;
      }
      /**
       * @type {*}
       */
      get data() {
        return this[kData];
      }
    };
    Object.defineProperty(MessageEvent.prototype, "data", { enumerable: true });
    var EventTarget = {
      /**
       * Register an event listener.
       *
       * @param {String} type A string representing the event type to listen for
       * @param {(Function|Object)} handler The listener to add
       * @param {Object} [options] An options object specifies characteristics about
       *     the event listener
       * @param {Boolean} [options.once=false] A `Boolean` indicating that the
       *     listener should be invoked at most once after being added. If `true`,
       *     the listener would be automatically removed when invoked.
       * @public
       */
      addEventListener(type, handler, options = {}) {
        for (const listener of this.listeners(type)) {
          if (!options[kForOnEventAttribute] && listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            return;
          }
        }
        let wrapper;
        if (type === "message") {
          wrapper = function onMessage(data, isBinary) {
            const event = new MessageEvent("message", {
              data: isBinary ? data : data.toString()
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "close") {
          wrapper = function onClose(code, message) {
            const event = new CloseEvent("close", {
              code,
              reason: message.toString(),
              wasClean: this._closeFrameReceived && this._closeFrameSent
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "error") {
          wrapper = function onError(error) {
            const event = new ErrorEvent("error", {
              error,
              message: error.message
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "open") {
          wrapper = function onOpen() {
            const event = new Event("open");
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else {
          return;
        }
        wrapper[kForOnEventAttribute] = !!options[kForOnEventAttribute];
        wrapper[kListener] = handler;
        if (options.once) {
          this.once(type, wrapper);
        } else {
          this.on(type, wrapper);
        }
      },
      /**
       * Remove an event listener.
       *
       * @param {String} type A string representing the event type to remove
       * @param {(Function|Object)} handler The listener to remove
       * @public
       */
      removeEventListener(type, handler) {
        for (const listener of this.listeners(type)) {
          if (listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            this.removeListener(type, listener);
            break;
          }
        }
      }
    };
    module2.exports = {
      CloseEvent,
      ErrorEvent,
      Event,
      EventTarget,
      MessageEvent
    };
    function callListener(listener, thisArg, event) {
      if (typeof listener === "object" && listener.handleEvent) {
        listener.handleEvent.call(listener, event);
      } else {
        listener.call(thisArg, event);
      }
    }
  }
});

// node_modules/ws/lib/extension.js
var require_extension = __commonJS({
  "node_modules/ws/lib/extension.js"(exports2, module2) {
    "use strict";
    var { tokenChars } = require_validation();
    function push(dest, name, elem) {
      if (dest[name] === void 0) dest[name] = [elem];
      else dest[name].push(elem);
    }
    function parse(header) {
      const offers = /* @__PURE__ */ Object.create(null);
      let params = /* @__PURE__ */ Object.create(null);
      let mustUnescape = false;
      let isEscaping = false;
      let inQuotes = false;
      let extensionName;
      let paramName;
      let start = -1;
      let code = -1;
      let end = -1;
      let i = 0;
      for (; i < header.length; i++) {
        code = header.charCodeAt(i);
        if (extensionName === void 0) {
          if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (i !== 0 && (code === 32 || code === 9)) {
            if (end === -1 && start !== -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            const name = header.slice(start, end);
            if (code === 44) {
              push(offers, name, params);
              params = /* @__PURE__ */ Object.create(null);
            } else {
              extensionName = name;
            }
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        } else if (paramName === void 0) {
          if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (code === 32 || code === 9) {
            if (end === -1 && start !== -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            push(params, header.slice(start, end), true);
            if (code === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            start = end = -1;
          } else if (code === 61 && start !== -1 && end === -1) {
            paramName = header.slice(start, i);
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        } else {
          if (isEscaping) {
            if (tokenChars[code] !== 1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (start === -1) start = i;
            else if (!mustUnescape) mustUnescape = true;
            isEscaping = false;
          } else if (inQuotes) {
            if (tokenChars[code] === 1) {
              if (start === -1) start = i;
            } else if (code === 34 && start !== -1) {
              inQuotes = false;
              end = i;
            } else if (code === 92) {
              isEscaping = true;
            } else {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
          } else if (code === 34 && header.charCodeAt(i - 1) === 61) {
            inQuotes = true;
          } else if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (start !== -1 && (code === 32 || code === 9)) {
            if (end === -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            let value = header.slice(start, end);
            if (mustUnescape) {
              value = value.replace(/\\/g, "");
              mustUnescape = false;
            }
            push(params, paramName, value);
            if (code === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            paramName = void 0;
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        }
      }
      if (start === -1 || inQuotes || code === 32 || code === 9) {
        throw new SyntaxError("Unexpected end of input");
      }
      if (end === -1) end = i;
      const token = header.slice(start, end);
      if (extensionName === void 0) {
        push(offers, token, params);
      } else {
        if (paramName === void 0) {
          push(params, token, true);
        } else if (mustUnescape) {
          push(params, paramName, token.replace(/\\/g, ""));
        } else {
          push(params, paramName, token);
        }
        push(offers, extensionName, params);
      }
      return offers;
    }
    function format(extensions) {
      return Object.keys(extensions).map((extension2) => {
        let configurations = extensions[extension2];
        if (!Array.isArray(configurations)) configurations = [configurations];
        return configurations.map((params) => {
          return [extension2].concat(
            Object.keys(params).map((k) => {
              let values = params[k];
              if (!Array.isArray(values)) values = [values];
              return values.map((v) => v === true ? k : `${k}=${v}`).join("; ");
            })
          ).join("; ");
        }).join(", ");
      }).join(", ");
    }
    module2.exports = { format, parse };
  }
});

// node_modules/ws/lib/websocket.js
var require_websocket = __commonJS({
  "node_modules/ws/lib/websocket.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events");
    var https = require("https");
    var http2 = require("http");
    var net = require("net");
    var querystring = require("querystring");
    var tls = require("tls");
    var { randomBytes, createHash: createHash2 } = require("crypto");
    var { Duplex, Readable } = require("stream");
    var { URL: URL2 } = require("url");
    var PerMessageDeflate2 = require_permessage_deflate();
    var Receiver2 = require_receiver();
    var Sender2 = require_sender();
    var { isBlob } = require_validation();
    var {
      BINARY_TYPES,
      CLOSE_TIMEOUT,
      EMPTY_BUFFER,
      GUID,
      kForOnEventAttribute,
      kListener,
      kStatusCode,
      kWebSocket,
      NOOP
    } = require_constants();
    var {
      EventTarget: { addEventListener, removeEventListener }
    } = require_event_target();
    var { format, parse } = require_extension();
    var { toBuffer } = require_buffer_util();
    var kAborted = /* @__PURE__ */ Symbol("kAborted");
    var protocolVersions = [8, 13];
    var readyStates = ["CONNECTING", "OPEN", "CLOSING", "CLOSED"];
    var subprotocolRegex = /^[!#$%&'*+\-.0-9A-Z^_`|a-z~]+$/;
    var WebSocket2 = class _WebSocket extends EventEmitter {
      /**
       * Create a new `WebSocket`.
       *
       * @param {(String|URL)} address The URL to which to connect
       * @param {(String|String[])} [protocols] The subprotocols
       * @param {Object} [options] Connection options
       */
      constructor(address, protocols, options) {
        super();
        this._binaryType = BINARY_TYPES[0];
        this._closeCode = 1006;
        this._closeFrameReceived = false;
        this._closeFrameSent = false;
        this._closeMessage = EMPTY_BUFFER;
        this._closeTimer = null;
        this._errorEmitted = false;
        this._extensions = {};
        this._paused = false;
        this._protocol = "";
        this._readyState = _WebSocket.CONNECTING;
        this._receiver = null;
        this._sender = null;
        this._socket = null;
        if (address !== null) {
          this._bufferedAmount = 0;
          this._isServer = false;
          this._redirects = 0;
          if (protocols === void 0) {
            if (!options || options.protocols === void 0) {
              protocols = [];
            } else if (Array.isArray(options.protocols)) {
              protocols = options.protocols;
            } else {
              protocols = [options.protocols];
            }
          } else if (!Array.isArray(protocols)) {
            if (typeof protocols === "object" && protocols !== null) {
              options = protocols;
              if (options.protocols === void 0) {
                protocols = [];
              } else if (Array.isArray(options.protocols)) {
                protocols = options.protocols;
              } else {
                protocols = [options.protocols];
              }
            } else {
              protocols = [protocols];
            }
          }
          options = initAsClient(this, address, protocols, options);
        } else {
          this._isServer = true;
        }
        if (options.autoPong) {
          this._autoPong = true;
          this._autoPongComplete = () => autoPongComplete(this);
          this._pendingAutoPongs = 0;
          this._maxPendingAutoPongs = options.maxPendingAutoPongs | 0;
        }
        this._closeTimeout = options.closeTimeout;
      }
      /**
       * For historical reasons, the custom "nodebuffer" type is used by the default
       * instead of "blob".
       *
       * @type {String}
       */
      get binaryType() {
        return this._binaryType;
      }
      set binaryType(type) {
        if (!BINARY_TYPES.includes(type)) return;
        this._binaryType = type;
        if (this._receiver) this._receiver._binaryType = type;
      }
      /**
       * @type {Number}
       */
      get bufferedAmount() {
        if (!this._socket) return this._bufferedAmount;
        return this._socket._writableState.length + this._sender._bufferedBytes;
      }
      /**
       * @type {String}
       */
      get extensions() {
        return Object.keys(this._extensions).join();
      }
      /**
       * @type {Boolean}
       */
      get isPaused() {
        return this._paused;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onclose() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onerror() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onopen() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onmessage() {
        return null;
      }
      /**
       * @type {String}
       */
      get protocol() {
        return this._protocol;
      }
      /**
       * @type {Number}
       */
      get readyState() {
        return this._readyState;
      }
      /**
       * @type {String}
       */
      get url() {
        return this._url;
      }
      /**
       * Set up the socket and the internal resources.
       *
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Object} options Options object
       * @param {Boolean} [options.allowSynchronousEvents=false] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message size
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @private
       */
      setSocket(socket, head, options) {
        const receiver = new Receiver2({
          allowSynchronousEvents: options.allowSynchronousEvents,
          binaryType: this.binaryType,
          extensions: this._extensions,
          isServer: this._isServer,
          maxBufferedChunks: options.maxBufferedChunks,
          maxFragments: options.maxFragments,
          maxPayload: options.maxPayload,
          skipUTF8Validation: options.skipUTF8Validation
        });
        const sender = new Sender2(socket, this._extensions, options.generateMask);
        this._receiver = receiver;
        this._sender = sender;
        this._socket = socket;
        receiver[kWebSocket] = this;
        sender[kWebSocket] = this;
        socket[kWebSocket] = this;
        receiver.on("conclude", receiverOnConclude);
        receiver.on("drain", receiverOnDrain);
        receiver.on("error", receiverOnError);
        receiver.on("message", receiverOnMessage);
        receiver.on("ping", receiverOnPing);
        receiver.on("pong", receiverOnPong);
        sender.onerror = senderOnError;
        if (socket.setTimeout) socket.setTimeout(0);
        if (socket.setNoDelay) socket.setNoDelay();
        if (head.length > 0) socket.unshift(head);
        socket.on("close", socketOnClose);
        socket.on("data", socketOnData);
        socket.on("end", socketOnEnd);
        socket.on("error", socketOnError);
        this._readyState = _WebSocket.OPEN;
        this.emit("open");
      }
      /**
       * Emit the `'close'` event.
       *
       * @private
       */
      emitClose() {
        if (!this._socket) {
          this._readyState = _WebSocket.CLOSED;
          this.emit("close", this._closeCode, this._closeMessage);
          return;
        }
        if (this._extensions[PerMessageDeflate2.extensionName]) {
          this._extensions[PerMessageDeflate2.extensionName].cleanup();
        }
        this._receiver.removeAllListeners();
        this._readyState = _WebSocket.CLOSED;
        this.emit("close", this._closeCode, this._closeMessage);
      }
      /**
       * Start a closing handshake.
       *
       *          +----------+   +-----------+   +----------+
       *     - - -|ws.close()|-->|close frame|-->|ws.close()|- - -
       *    |     +----------+   +-----------+   +----------+     |
       *          +----------+   +-----------+         |
       * CLOSING  |ws.close()|<--|close frame|<--+-----+       CLOSING
       *          +----------+   +-----------+   |
       *    |           |                        |   +---+        |
       *                +------------------------+-->|fin| - - - -
       *    |         +---+                      |   +---+
       *     - - - - -|fin|<---------------------+
       *              +---+
       *
       * @param {Number} [code] Status code explaining why the connection is closing
       * @param {(String|Buffer)} [data] The reason why the connection is
       *     closing
       * @public
       */
      close(code, data) {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this.readyState === _WebSocket.CLOSING) {
          if (this._closeFrameSent && (this._closeFrameReceived || this._receiver._writableState.errorEmitted)) {
            this._socket.end();
          }
          return;
        }
        this._sender.close(code, data, !this._isServer, (err) => {
          if (err) return;
          this._closeFrameSent = true;
          if (this._closeFrameReceived || this._receiver._writableState.errorEmitted) {
            this._socket.end();
          }
        });
        this._readyState = _WebSocket.CLOSING;
        setCloseTimer(this);
      }
      /**
       * Pause the socket.
       *
       * @public
       */
      pause() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = true;
        this._socket.pause();
      }
      /**
       * Send a ping.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the ping is sent
       * @public
       */
      ping(data, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data === "function") {
          cb = data;
          data = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.ping(data || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Send a pong.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the pong is sent
       * @public
       */
      pong(data, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data === "function") {
          cb = data;
          data = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.pong(data || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Resume the socket.
       *
       * @public
       */
      resume() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = false;
        if (!this._receiver._writableState.needDrain) this._socket.resume();
      }
      /**
       * Send a data message.
       *
       * @param {*} data The message to send
       * @param {Object} [options] Options object
       * @param {Boolean} [options.binary] Specifies whether `data` is binary or
       *     text
       * @param {Boolean} [options.compress] Specifies whether or not to compress
       *     `data`
       * @param {Boolean} [options.fin=true] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when data is written out
       * @public
       */
      send(data, options, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof options === "function") {
          cb = options;
          options = {};
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        const opts = {
          binary: typeof data !== "string",
          mask: !this._isServer,
          compress: true,
          fin: true,
          ...options
        };
        if (!this._extensions[PerMessageDeflate2.extensionName]) {
          opts.compress = false;
        }
        this._sender.send(data || EMPTY_BUFFER, opts, cb);
      }
      /**
       * Forcibly close the connection.
       *
       * @public
       */
      terminate() {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this._socket) {
          this._readyState = _WebSocket.CLOSING;
          this._socket.destroy();
        }
      }
    };
    Object.defineProperty(WebSocket2, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket2.prototype, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket2, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket2.prototype, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket2, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket2.prototype, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket2, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    Object.defineProperty(WebSocket2.prototype, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    [
      "binaryType",
      "bufferedAmount",
      "extensions",
      "isPaused",
      "protocol",
      "readyState",
      "url"
    ].forEach((property) => {
      Object.defineProperty(WebSocket2.prototype, property, { enumerable: true });
    });
    ["open", "error", "close", "message"].forEach((method) => {
      Object.defineProperty(WebSocket2.prototype, `on${method}`, {
        enumerable: true,
        get() {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) return listener[kListener];
          }
          return null;
        },
        set(handler) {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) {
              this.removeListener(method, listener);
              break;
            }
          }
          if (typeof handler !== "function") return;
          this.addEventListener(method, handler, {
            [kForOnEventAttribute]: true
          });
        }
      });
    });
    WebSocket2.prototype.addEventListener = addEventListener;
    WebSocket2.prototype.removeEventListener = removeEventListener;
    module2.exports = WebSocket2;
    function initAsClient(websocket, address, protocols, options) {
      const opts = {
        allowSynchronousEvents: true,
        autoPong: true,
        closeTimeout: CLOSE_TIMEOUT,
        protocolVersion: protocolVersions[1],
        maxBufferedChunks: 256 * 1024,
        maxFragments: 16 * 1024,
        maxPayload: 100 * 1024 * 1024,
        maxPendingAutoPongs: 60,
        skipUTF8Validation: false,
        perMessageDeflate: true,
        followRedirects: false,
        maxRedirects: 10,
        ...options,
        socketPath: void 0,
        hostname: void 0,
        protocol: void 0,
        protocols: void 0,
        timeout: void 0,
        method: "GET",
        host: void 0,
        path: void 0,
        port: void 0
      };
      if (!protocolVersions.includes(opts.protocolVersion)) {
        throw new RangeError(
          `Unsupported protocol version: ${opts.protocolVersion} (supported versions: ${protocolVersions.join(", ")})`
        );
      }
      let parsedUrl;
      if (address instanceof URL2) {
        parsedUrl = address;
      } else {
        try {
          parsedUrl = new URL2(address);
        } catch {
          throw new SyntaxError(`Invalid URL: ${address}`);
        }
      }
      if (parsedUrl.protocol === "http:" || parsedUrl.protocol === "https:") {
        parsedUrl = new URL2(parsedUrl);
        parsedUrl.protocol = parsedUrl.protocol === "http:" ? "ws:" : "wss:";
      }
      websocket._url = parsedUrl.href;
      const isSecure = parsedUrl.protocol === "wss:";
      const isIpcUrl = parsedUrl.protocol === "ws+unix:";
      let invalidUrlMessage;
      if (parsedUrl.protocol !== "ws:" && !isSecure && !isIpcUrl) {
        invalidUrlMessage = `The URL's protocol must be one of "ws:", "wss:", "http:", "https:", or "ws+unix:"`;
      } else if (isIpcUrl && !parsedUrl.pathname) {
        invalidUrlMessage = "The URL's pathname is empty";
      } else if (parsedUrl.hash) {
        invalidUrlMessage = "The URL contains a fragment identifier";
      }
      if (invalidUrlMessage) {
        const err = new SyntaxError(invalidUrlMessage);
        if (websocket._redirects === 0) {
          throw err;
        } else {
          emitErrorAndClose(websocket, err);
          return;
        }
      }
      const defaultPort = isSecure ? 443 : 80;
      const key = randomBytes(16).toString("base64");
      const request = isSecure ? https.request : http2.request;
      const protocolSet = /* @__PURE__ */ new Set();
      let perMessageDeflate;
      opts.createConnection = opts.createConnection || (isSecure ? tlsConnect : netConnect);
      opts.defaultPort = opts.defaultPort || defaultPort;
      opts.port = parsedUrl.port || defaultPort;
      opts.host = parsedUrl.hostname.startsWith("[") ? parsedUrl.hostname.slice(1, -1) : parsedUrl.hostname;
      opts.headers = {
        ...opts.headers,
        "Sec-WebSocket-Version": opts.protocolVersion,
        "Sec-WebSocket-Key": key,
        Connection: "Upgrade",
        Upgrade: "websocket"
      };
      opts.path = parsedUrl.pathname + parsedUrl.search;
      opts.timeout = opts.handshakeTimeout;
      if (opts.perMessageDeflate) {
        perMessageDeflate = new PerMessageDeflate2({
          ...opts.perMessageDeflate,
          isServer: false,
          maxPayload: opts.maxPayload
        });
        opts.headers["Sec-WebSocket-Extensions"] = format({
          [PerMessageDeflate2.extensionName]: perMessageDeflate.offer()
        });
      }
      if (protocols.length) {
        for (const protocol of protocols) {
          if (typeof protocol !== "string" || !subprotocolRegex.test(protocol) || protocolSet.has(protocol)) {
            throw new SyntaxError(
              "An invalid or duplicated subprotocol was specified"
            );
          }
          protocolSet.add(protocol);
        }
        opts.headers["Sec-WebSocket-Protocol"] = protocols.join(",");
      }
      if (opts.origin) {
        if (opts.protocolVersion < 13) {
          opts.headers["Sec-WebSocket-Origin"] = opts.origin;
        } else {
          opts.headers.Origin = opts.origin;
        }
      }
      if (parsedUrl.username || parsedUrl.password) {
        const username = querystring.unescape(parsedUrl.username);
        const password = querystring.unescape(parsedUrl.password);
        opts.auth = `${username}:${password}`;
      }
      if (isIpcUrl) {
        const i = opts.path.indexOf(":");
        if (i === -1) {
          opts.socketPath = opts.path;
          opts.path = "";
        } else {
          opts.socketPath = opts.path.slice(0, i);
          opts.path = opts.path.slice(i + 1);
        }
      }
      let req;
      if (opts.followRedirects) {
        if (websocket._redirects === 0) {
          websocket._originalIpc = isIpcUrl;
          websocket._originalSecure = isSecure;
          websocket._originalHostOrSocketPath = isIpcUrl ? opts.socketPath : parsedUrl.host;
          const headers = options && options.headers;
          options = { ...options, headers: {} };
          if (headers) {
            for (const [key2, value] of Object.entries(headers)) {
              options.headers[key2.toLowerCase()] = value;
            }
          }
        } else if (websocket.listenerCount("redirect") === 0) {
          const isSameHost = isIpcUrl ? websocket._originalIpc ? opts.socketPath === websocket._originalHostOrSocketPath : false : websocket._originalIpc ? false : parsedUrl.host === websocket._originalHostOrSocketPath;
          if (!isSameHost || websocket._originalSecure && !isSecure) {
            delete opts.headers.authorization;
            delete opts.headers.cookie;
            if (!isSameHost) delete opts.headers.host;
            opts.auth = void 0;
          }
        }
        if (opts.auth && !options.headers.authorization) {
          options.headers.authorization = "Basic " + Buffer.from(opts.auth).toString("base64");
        }
        try {
          req = websocket._req = request(opts);
        } catch (err) {
          if (websocket._redirects === 0) throw err;
          emitErrorAndClose(websocket, err);
          return;
        }
        if (websocket._redirects) {
          websocket.emit("redirect", websocket.url, req);
        }
      } else {
        req = websocket._req = request(opts);
      }
      if (opts.timeout) {
        req.on("timeout", () => {
          abortHandshake(websocket, req, "Opening handshake has timed out");
        });
      }
      req.on("error", (err) => {
        if (req === null || req[kAborted]) return;
        req = websocket._req = null;
        emitErrorAndClose(websocket, err);
      });
      req.on("information", (info) => {
        if (req[kAborted]) return;
        abortHandshake(
          websocket,
          req,
          `Unexpected server response: ${info.statusCode}`
        );
      });
      req.on("response", (res) => {
        if (req[kAborted]) return;
        const location = res.headers.location;
        const statusCode = res.statusCode;
        if (location && opts.followRedirects && statusCode >= 300 && statusCode < 400) {
          if (++websocket._redirects > opts.maxRedirects) {
            abortHandshake(websocket, req, "Maximum redirects exceeded");
            return;
          }
          req.abort();
          let addr;
          try {
            addr = new URL2(location, address);
          } catch (e) {
            const err = new SyntaxError(`Invalid URL: ${location}`);
            emitErrorAndClose(websocket, err);
            return;
          }
          initAsClient(websocket, addr, protocols, options);
        } else if (!websocket.emit("unexpected-response", req, res)) {
          abortHandshake(
            websocket,
            req,
            `Unexpected server response: ${res.statusCode}`
          );
        }
      });
      req.on("upgrade", (res, socket, head) => {
        if (req[kAborted]) return;
        websocket.emit("upgrade", res);
        if (websocket.readyState !== WebSocket2.CONNECTING) return;
        req = websocket._req = null;
        const upgrade = res.headers.upgrade;
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          abortHandshake(websocket, socket, "Invalid Upgrade header");
          return;
        }
        const digest = createHash2("sha1").update(key + GUID).digest("base64");
        if (res.headers["sec-websocket-accept"] !== digest) {
          abortHandshake(websocket, socket, "Invalid Sec-WebSocket-Accept header");
          return;
        }
        const serverProt = res.headers["sec-websocket-protocol"];
        let protError;
        if (serverProt !== void 0) {
          if (!protocolSet.size) {
            protError = "Server sent a subprotocol but none was requested";
          } else if (!protocolSet.has(serverProt)) {
            protError = "Server sent an invalid subprotocol";
          }
        } else if (protocolSet.size) {
          protError = "Server sent no subprotocol";
        }
        if (protError) {
          abortHandshake(websocket, socket, protError);
          return;
        }
        if (serverProt) websocket._protocol = serverProt;
        const secWebSocketExtensions = res.headers["sec-websocket-extensions"];
        if (secWebSocketExtensions !== void 0) {
          if (!perMessageDeflate) {
            const message = "Server sent a Sec-WebSocket-Extensions header but no extension was requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          let extensions;
          try {
            extensions = parse(secWebSocketExtensions);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          const extensionNames = Object.keys(extensions);
          if (extensionNames.length !== 1 || extensionNames[0] !== PerMessageDeflate2.extensionName) {
            const message = "Server indicated an extension that was not requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          try {
            perMessageDeflate.accept(extensions[PerMessageDeflate2.extensionName]);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          websocket._extensions[PerMessageDeflate2.extensionName] = perMessageDeflate;
        }
        websocket.setSocket(socket, head, {
          allowSynchronousEvents: opts.allowSynchronousEvents,
          generateMask: opts.generateMask,
          maxBufferedChunks: opts.maxBufferedChunks,
          maxFragments: opts.maxFragments,
          maxPayload: opts.maxPayload,
          skipUTF8Validation: opts.skipUTF8Validation
        });
      });
      if (opts.finishRequest) {
        opts.finishRequest(req, websocket);
      } else {
        req.end();
      }
      return opts;
    }
    function emitErrorAndClose(websocket, err) {
      websocket._readyState = WebSocket2.CLOSING;
      websocket._errorEmitted = true;
      websocket.emit("error", err);
      websocket.emitClose();
    }
    function netConnect(options) {
      options.path = options.socketPath;
      return net.connect(options);
    }
    function tlsConnect(options) {
      options.path = void 0;
      if (!options.servername && options.servername !== "") {
        options.servername = net.isIP(options.host) ? "" : options.host;
      }
      return tls.connect(options);
    }
    function abortHandshake(websocket, stream, message) {
      websocket._readyState = WebSocket2.CLOSING;
      const err = new Error(message);
      Error.captureStackTrace(err, abortHandshake);
      if (stream.setHeader) {
        stream[kAborted] = true;
        stream.abort();
        if (stream.socket && !stream.socket.destroyed) {
          stream.socket.destroy();
        }
        process.nextTick(emitErrorAndClose, websocket, err);
      } else {
        stream.destroy(err);
        stream.once("error", websocket.emit.bind(websocket, "error"));
        stream.once("close", websocket.emitClose.bind(websocket));
      }
    }
    function sendAfterClose(websocket, data, cb) {
      if (data) {
        const length = isBlob(data) ? data.size : toBuffer(data).length;
        if (websocket._socket) websocket._sender._bufferedBytes += length;
        else websocket._bufferedAmount += length;
      }
      if (cb) {
        const err = new Error(
          `WebSocket is not open: readyState ${websocket.readyState} (${readyStates[websocket.readyState]})`
        );
        process.nextTick(cb, err);
      }
    }
    function receiverOnConclude(code, reason) {
      const websocket = this[kWebSocket];
      websocket._closeFrameReceived = true;
      websocket._closeCode = code;
      if (reason.length === 0) {
        websocket._closeMessage = EMPTY_BUFFER;
      } else {
        websocket._closeMessage = Buffer.allocUnsafeSlow(reason.length);
        websocket._closeMessage.set(reason);
      }
      if (websocket._socket[kWebSocket] === void 0) return;
      websocket._socket.removeListener("data", socketOnData);
      process.nextTick(resume, websocket._socket);
      if (code === 1005) websocket.close();
      else websocket.close(code, reason);
    }
    function receiverOnDrain() {
      const websocket = this[kWebSocket];
      if (!websocket.isPaused) websocket._socket.resume();
    }
    function receiverOnError(err) {
      const websocket = this[kWebSocket];
      if (websocket._socket[kWebSocket] !== void 0) {
        websocket._socket.removeListener("data", socketOnData);
        process.nextTick(resume, websocket._socket);
        websocket.close(err[kStatusCode]);
      }
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err);
      }
    }
    function receiverOnFinish() {
      this[kWebSocket].emitClose();
    }
    function receiverOnMessage(data, isBinary) {
      this[kWebSocket].emit("message", data, isBinary);
    }
    function receiverOnPing(data) {
      const websocket = this[kWebSocket];
      if (websocket._autoPong && websocket.readyState === WebSocket2.OPEN) {
        if (websocket._maxPendingAutoPongs > 0 && websocket._pendingAutoPongs >= websocket._maxPendingAutoPongs) {
          websocket.terminate();
        } else {
          websocket._pendingAutoPongs++;
          websocket.pong(data, !this._isServer, websocket._autoPongComplete);
        }
      }
      websocket.emit("ping", data);
    }
    function autoPongComplete(websocket) {
      websocket._pendingAutoPongs--;
    }
    function receiverOnPong(data) {
      this[kWebSocket].emit("pong", data);
    }
    function resume(stream) {
      stream.resume();
    }
    function senderOnError(err) {
      const websocket = this[kWebSocket];
      if (websocket.readyState === WebSocket2.CLOSED) return;
      if (websocket.readyState === WebSocket2.OPEN) {
        websocket._readyState = WebSocket2.CLOSING;
        setCloseTimer(websocket);
      }
      this._socket.end();
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err);
      }
    }
    function setCloseTimer(websocket) {
      websocket._closeTimer = setTimeout(
        websocket._socket.destroy.bind(websocket._socket),
        websocket._closeTimeout
      );
    }
    function socketOnClose() {
      const websocket = this[kWebSocket];
      this.removeListener("close", socketOnClose);
      this.removeListener("data", socketOnData);
      this.removeListener("end", socketOnEnd);
      websocket._readyState = WebSocket2.CLOSING;
      if (!this._readableState.endEmitted && !websocket._closeFrameReceived && !websocket._receiver._writableState.errorEmitted && this._readableState.length !== 0) {
        const chunk = this.read(this._readableState.length);
        websocket._receiver.write(chunk);
      }
      websocket._receiver.end();
      this[kWebSocket] = void 0;
      clearTimeout(websocket._closeTimer);
      if (websocket._receiver._writableState.finished || websocket._receiver._writableState.errorEmitted) {
        websocket.emitClose();
      } else {
        websocket._receiver.on("error", receiverOnFinish);
        websocket._receiver.on("finish", receiverOnFinish);
      }
    }
    function socketOnData(chunk) {
      if (!this[kWebSocket]._receiver.write(chunk)) {
        this.pause();
      }
    }
    function socketOnEnd() {
      const websocket = this[kWebSocket];
      websocket._readyState = WebSocket2.CLOSING;
      websocket._receiver.end();
      this.end();
    }
    function socketOnError() {
      const websocket = this[kWebSocket];
      this.removeListener("error", socketOnError);
      this.on("error", NOOP);
      if (websocket) {
        websocket._readyState = WebSocket2.CLOSING;
        this.destroy();
      }
    }
  }
});

// node_modules/ws/lib/stream.js
var require_stream = __commonJS({
  "node_modules/ws/lib/stream.js"(exports2, module2) {
    "use strict";
    var WebSocket2 = require_websocket();
    var { Duplex } = require("stream");
    function emitClose(stream) {
      stream.emit("close");
    }
    function duplexOnEnd() {
      if (!this.destroyed && this._writableState.finished) {
        this.destroy();
      }
    }
    function duplexOnError(err) {
      this.removeListener("error", duplexOnError);
      this.destroy();
      if (this.listenerCount("error") === 0) {
        this.emit("error", err);
      }
    }
    function createWebSocketStream2(ws, options) {
      let terminateOnDestroy = true;
      const duplex = new Duplex({
        ...options,
        autoDestroy: false,
        emitClose: false,
        objectMode: false,
        writableObjectMode: false
      });
      ws.on("message", function message(msg, isBinary) {
        const data = !isBinary && duplex._readableState.objectMode ? msg.toString() : msg;
        if (!duplex.push(data)) ws.pause();
      });
      ws.once("error", function error(err) {
        if (duplex.destroyed) return;
        terminateOnDestroy = false;
        duplex.destroy(err);
      });
      ws.once("close", function close() {
        if (duplex.destroyed) return;
        duplex.push(null);
      });
      duplex._destroy = function(err, callback) {
        if (ws.readyState === ws.CLOSED) {
          callback(err);
          process.nextTick(emitClose, duplex);
          return;
        }
        let called = false;
        ws.once("error", function error(err2) {
          called = true;
          callback(err2);
        });
        ws.once("close", function close() {
          if (!called) callback(err);
          process.nextTick(emitClose, duplex);
        });
        if (terminateOnDestroy) ws.terminate();
      };
      duplex._final = function(callback) {
        if (ws.readyState === ws.CONNECTING) {
          ws.once("open", function open() {
            duplex._final(callback);
          });
          return;
        }
        if (ws._socket === null) return;
        if (ws._socket._writableState.finished) {
          callback();
          if (duplex._readableState.endEmitted) duplex.destroy();
        } else {
          ws._socket.once("finish", function finish() {
            callback();
          });
          ws.close();
        }
      };
      duplex._read = function() {
        if (ws.isPaused) ws.resume();
      };
      duplex._write = function(chunk, encoding, callback) {
        if (ws.readyState === ws.CONNECTING) {
          ws.once("open", function open() {
            duplex._write(chunk, encoding, callback);
          });
          return;
        }
        ws.send(chunk, callback);
      };
      duplex.on("end", duplexOnEnd);
      duplex.on("error", duplexOnError);
      return duplex;
    }
    module2.exports = createWebSocketStream2;
  }
});

// node_modules/ws/lib/subprotocol.js
var require_subprotocol = __commonJS({
  "node_modules/ws/lib/subprotocol.js"(exports2, module2) {
    "use strict";
    var { tokenChars } = require_validation();
    function parse(header) {
      const protocols = /* @__PURE__ */ new Set();
      let start = -1;
      let end = -1;
      let i = 0;
      for (i; i < header.length; i++) {
        const code = header.charCodeAt(i);
        if (end === -1 && tokenChars[code] === 1) {
          if (start === -1) start = i;
        } else if (i !== 0 && (code === 32 || code === 9)) {
          if (end === -1 && start !== -1) end = i;
        } else if (code === 44) {
          if (start === -1) {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
          if (end === -1) end = i;
          const protocol2 = header.slice(start, end);
          if (protocols.has(protocol2)) {
            throw new SyntaxError(`The "${protocol2}" subprotocol is duplicated`);
          }
          protocols.add(protocol2);
          start = end = -1;
        } else {
          throw new SyntaxError(`Unexpected character at index ${i}`);
        }
      }
      if (start === -1 || end !== -1) {
        throw new SyntaxError("Unexpected end of input");
      }
      const protocol = header.slice(start, i);
      if (protocols.has(protocol)) {
        throw new SyntaxError(`The "${protocol}" subprotocol is duplicated`);
      }
      protocols.add(protocol);
      return protocols;
    }
    module2.exports = { parse };
  }
});

// node_modules/ws/lib/websocket-server.js
var require_websocket_server = __commonJS({
  "node_modules/ws/lib/websocket-server.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events");
    var http2 = require("http");
    var { Duplex } = require("stream");
    var { createHash: createHash2 } = require("crypto");
    var extension2 = require_extension();
    var PerMessageDeflate2 = require_permessage_deflate();
    var subprotocol2 = require_subprotocol();
    var WebSocket2 = require_websocket();
    var { CLOSE_TIMEOUT, GUID, kWebSocket } = require_constants();
    var keyRegex = /^[+/0-9A-Za-z]{22}==$/;
    var RUNNING = 0;
    var CLOSING = 1;
    var CLOSED = 2;
    var WebSocketServer2 = class extends EventEmitter {
      /**
       * Create a `WebSocketServer` instance.
       *
       * @param {Object} options Configuration options
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Boolean} [options.autoPong=true] Specifies whether or not to
       *     automatically send a pong in response to a ping
       * @param {Number} [options.backlog=511] The maximum length of the queue of
       *     pending connections
       * @param {Boolean} [options.clientTracking=true] Specifies whether or not to
       *     track clients
       * @param {Number} [options.closeTimeout=30000] Duration in milliseconds to
       *     wait for the closing handshake to finish after `websocket.close()` is
       *     called
       * @param {Function} [options.handleProtocols] A hook to handle protocols
       * @param {String} [options.host] The hostname where to bind the server
       * @param {Number} [options.maxBufferedChunks=262144] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=16384] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=104857600] The maximum allowed message
       *     size
       * @param {Number} [options.maxPendingAutoPongs=60] The maximum number of
       *     pending automatic pongs
       * @param {Boolean} [options.noServer=false] Enable no server mode
       * @param {String} [options.path] Accept only connections matching this path
       * @param {(Boolean|Object)} [options.perMessageDeflate=false] Enable/disable
       *     permessage-deflate
       * @param {Number} [options.port] The port where to bind the server
       * @param {(http.Server|https.Server)} [options.server] A pre-created HTTP/S
       *     server to use
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @param {Function} [options.verifyClient] A hook to reject connections
       * @param {Function} [options.WebSocket=WebSocket] Specifies the `WebSocket`
       *     class to use. It must be the `WebSocket` class or class that extends it
       * @param {Function} [callback] A listener for the `listening` event
       */
      constructor(options, callback) {
        super();
        options = {
          allowSynchronousEvents: true,
          autoPong: true,
          maxBufferedChunks: 256 * 1024,
          maxFragments: 16 * 1024,
          maxPayload: 100 * 1024 * 1024,
          maxPendingAutoPongs: 60,
          skipUTF8Validation: false,
          perMessageDeflate: false,
          handleProtocols: null,
          clientTracking: true,
          closeTimeout: CLOSE_TIMEOUT,
          verifyClient: null,
          noServer: false,
          backlog: null,
          // use default (511 as implemented in net.js)
          server: null,
          host: null,
          path: null,
          port: null,
          WebSocket: WebSocket2,
          ...options
        };
        if (options.port == null && !options.server && !options.noServer || options.port != null && (options.server || options.noServer) || options.server && options.noServer) {
          throw new TypeError(
            'One and only one of the "port", "server", or "noServer" options must be specified'
          );
        }
        if (options.port != null) {
          this._server = http2.createServer((req, res) => {
            const body = http2.STATUS_CODES[426];
            res.writeHead(426, {
              Connection: "Upgrade",
              "Content-Length": body.length,
              "Content-Type": "text/plain",
              Upgrade: "websocket"
            });
            res.end(body);
          });
          this._server.listen(
            options.port,
            options.host,
            options.backlog,
            callback
          );
        } else if (options.server) {
          this._server = options.server;
        }
        if (this._server) {
          const emitConnection = this.emit.bind(this, "connection");
          this._removeListeners = addListeners(this._server, {
            listening: this.emit.bind(this, "listening"),
            error: this.emit.bind(this, "error"),
            upgrade: (req, socket, head) => {
              this.handleUpgrade(req, socket, head, emitConnection);
            }
          });
        }
        if (options.perMessageDeflate === true) options.perMessageDeflate = {};
        if (options.clientTracking) {
          this.clients = /* @__PURE__ */ new Set();
          this._shouldEmitClose = false;
        }
        this.options = options;
        this._state = RUNNING;
      }
      /**
       * Returns the bound address, the address family name, and port of the server
       * as reported by the operating system if listening on an IP socket.
       * If the server is listening on a pipe or UNIX domain socket, the name is
       * returned as a string.
       *
       * @return {(Object|String|null)} The address of the server
       * @public
       */
      address() {
        if (this.options.noServer) {
          throw new Error('The server is operating in "noServer" mode');
        }
        if (!this._server) return null;
        return this._server.address();
      }
      /**
       * Stop the server from accepting new connections and emit the `'close'` event
       * when all existing connections are closed.
       *
       * @param {Function} [cb] A one-time listener for the `'close'` event
       * @public
       */
      close(cb) {
        if (this._state === CLOSED) {
          if (cb) {
            this.once("close", () => {
              cb(new Error("The server is not running"));
            });
          }
          process.nextTick(emitClose, this);
          return;
        }
        if (cb) this.once("close", cb);
        if (this._state === CLOSING) return;
        this._state = CLOSING;
        if (this.options.noServer || this.options.server) {
          if (this._server) {
            this._removeListeners();
            this._removeListeners = this._server = null;
          }
          if (this.clients) {
            if (!this.clients.size) {
              process.nextTick(emitClose, this);
            } else {
              this._shouldEmitClose = true;
            }
          } else {
            process.nextTick(emitClose, this);
          }
        } else {
          const server2 = this._server;
          this._removeListeners();
          this._removeListeners = this._server = null;
          server2.close(() => {
            emitClose(this);
          });
        }
      }
      /**
       * See if a given request should be handled by this server instance.
       *
       * @param {http.IncomingMessage} req Request object to inspect
       * @return {Boolean} `true` if the request is valid, else `false`
       * @public
       */
      shouldHandle(req) {
        if (this.options.path) {
          const index = req.url.indexOf("?");
          const pathname = index !== -1 ? req.url.slice(0, index) : req.url;
          if (pathname !== this.options.path) return false;
        }
        return true;
      }
      /**
       * Handle a HTTP Upgrade request.
       *
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @public
       */
      handleUpgrade(req, socket, head, cb) {
        socket.on("error", socketOnError);
        const key = req.headers["sec-websocket-key"];
        const upgrade = req.headers.upgrade;
        const version = req.headers["sec-websocket-version"];
        if (req.method !== "GET") {
          const message = "Invalid HTTP method";
          abortHandshakeOrEmitwsClientError(this, req, socket, 405, message, {
            Allow: "GET"
          });
          return;
        }
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          const message = "Invalid Upgrade header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (key === void 0 || !keyRegex.test(key)) {
          const message = "Missing or invalid Sec-WebSocket-Key header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (version !== "13" && version !== "8") {
          const message = "Missing or invalid Sec-WebSocket-Version header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message, {
            "Sec-WebSocket-Version": "13, 8"
          });
          return;
        }
        if (!this.shouldHandle(req)) {
          abortHandshake(socket, 400);
          return;
        }
        const secWebSocketProtocol = req.headers["sec-websocket-protocol"];
        let protocols = /* @__PURE__ */ new Set();
        if (secWebSocketProtocol !== void 0) {
          try {
            protocols = subprotocol2.parse(secWebSocketProtocol);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Protocol header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        const secWebSocketExtensions = req.headers["sec-websocket-extensions"];
        const extensions = {};
        if (this.options.perMessageDeflate && secWebSocketExtensions !== void 0) {
          const perMessageDeflate = new PerMessageDeflate2({
            ...this.options.perMessageDeflate,
            isServer: true,
            maxPayload: this.options.maxPayload
          });
          try {
            const offers = extension2.parse(secWebSocketExtensions);
            if (offers[PerMessageDeflate2.extensionName]) {
              perMessageDeflate.accept(offers[PerMessageDeflate2.extensionName]);
              extensions[PerMessageDeflate2.extensionName] = perMessageDeflate;
            }
          } catch (err) {
            const message = "Invalid or unacceptable Sec-WebSocket-Extensions header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        if (this.options.verifyClient) {
          const info = {
            origin: req.headers[`${version === "8" ? "sec-websocket-origin" : "origin"}`],
            secure: !!(req.socket.authorized || req.socket.encrypted),
            req
          };
          if (this.options.verifyClient.length === 2) {
            this.options.verifyClient(info, (verified, code, message, headers) => {
              if (!verified) {
                return abortHandshake(socket, code || 401, message, headers);
              }
              this.completeUpgrade(
                extensions,
                key,
                protocols,
                req,
                socket,
                head,
                cb
              );
            });
            return;
          }
          if (!this.options.verifyClient(info)) return abortHandshake(socket, 401);
        }
        this.completeUpgrade(extensions, key, protocols, req, socket, head, cb);
      }
      /**
       * Upgrade the connection to WebSocket.
       *
       * @param {Object} extensions The accepted extensions
       * @param {String} key The value of the `Sec-WebSocket-Key` header
       * @param {Set} protocols The subprotocols
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @throws {Error} If called more than once with the same socket
       * @private
       */
      completeUpgrade(extensions, key, protocols, req, socket, head, cb) {
        if (!socket.readable || !socket.writable) return socket.destroy();
        if (socket[kWebSocket]) {
          throw new Error(
            "server.handleUpgrade() was called more than once with the same socket, possibly due to a misconfiguration"
          );
        }
        if (this._state > RUNNING) return abortHandshake(socket, 503);
        const digest = createHash2("sha1").update(key + GUID).digest("base64");
        const headers = [
          "HTTP/1.1 101 Switching Protocols",
          "Upgrade: websocket",
          "Connection: Upgrade",
          `Sec-WebSocket-Accept: ${digest}`
        ];
        const ws = new this.options.WebSocket(null, void 0, this.options);
        if (protocols.size) {
          const protocol = this.options.handleProtocols ? this.options.handleProtocols(protocols, req) : protocols.values().next().value;
          if (protocol) {
            headers.push(`Sec-WebSocket-Protocol: ${protocol}`);
            ws._protocol = protocol;
          }
        }
        if (extensions[PerMessageDeflate2.extensionName]) {
          const params = extensions[PerMessageDeflate2.extensionName].params;
          const value = extension2.format({
            [PerMessageDeflate2.extensionName]: [params]
          });
          headers.push(`Sec-WebSocket-Extensions: ${value}`);
          ws._extensions = extensions;
        }
        this.emit("headers", headers, req);
        socket.write(headers.concat("\r\n").join("\r\n"));
        socket.removeListener("error", socketOnError);
        ws.setSocket(socket, head, {
          allowSynchronousEvents: this.options.allowSynchronousEvents,
          maxBufferedChunks: this.options.maxBufferedChunks,
          maxFragments: this.options.maxFragments,
          maxPayload: this.options.maxPayload,
          skipUTF8Validation: this.options.skipUTF8Validation
        });
        if (this.clients) {
          this.clients.add(ws);
          ws.on("close", () => {
            this.clients.delete(ws);
            if (this._shouldEmitClose && !this.clients.size) {
              process.nextTick(emitClose, this);
            }
          });
        }
        cb(ws, req);
      }
    };
    module2.exports = WebSocketServer2;
    function addListeners(server2, map) {
      for (const event of Object.keys(map)) server2.on(event, map[event]);
      return function removeListeners() {
        for (const event of Object.keys(map)) {
          server2.removeListener(event, map[event]);
        }
      };
    }
    function emitClose(server2) {
      server2._state = CLOSED;
      server2.emit("close");
    }
    function socketOnError() {
      this.destroy();
    }
    function abortHandshake(socket, code, message, headers) {
      message = message || http2.STATUS_CODES[code];
      headers = {
        Connection: "close",
        "Content-Type": "text/html",
        "Content-Length": Buffer.byteLength(message),
        ...headers
      };
      socket.once("finish", socket.destroy);
      socket.end(
        `HTTP/1.1 ${code} ${http2.STATUS_CODES[code]}\r
` + Object.keys(headers).map((h) => `${h}: ${headers[h]}`).join("\r\n") + "\r\n\r\n" + message
      );
    }
    function abortHandshakeOrEmitwsClientError(server2, req, socket, code, message, headers) {
      if (server2.listenerCount("wsClientError")) {
        const err = new Error(message);
        Error.captureStackTrace(err, abortHandshakeOrEmitwsClientError);
        server2.emit("wsClientError", err, socket, req);
      } else {
        abortHandshake(socket, code, message, headers);
      }
    }
  }
});

// src/server.js
var import_node_http = __toESM(require("node:http"), 1);
var import_node_crypto = require("node:crypto");
var import_node_zlib = require("node:zlib");

// node_modules/ws/wrapper.mjs
var import_stream = __toESM(require_stream(), 1);
var import_extension = __toESM(require_extension(), 1);
var import_permessage_deflate = __toESM(require_permessage_deflate(), 1);
var import_receiver = __toESM(require_receiver(), 1);
var import_sender = __toESM(require_sender(), 1);
var import_subprotocol = __toESM(require_subprotocol(), 1);
var import_websocket = __toESM(require_websocket(), 1);
var import_websocket_server = __toESM(require_websocket_server(), 1);

// src/game.js
var MAX_PLAYERS = 6;
var MAX_MONEY = 1e7;
var UNDO_STEPS = 20;
var LOG_ROUNDS = 100;
var Refused = class extends Error {
};
var refuse = (msg) => {
  throw new Refused(msg);
};
var newTable = (code) => ({
  code,
  on: false,
  open: true,
  host: null,
  players: [],
  turn: null,
  pot: 0,
  round: 1,
  log: [],
  last: null,
  ended: null,
  undo: [],
  ids: 0,
  wins: 0
});
var amount = (n, min = 1) => Number.isInteger(n) && n >= min && n <= MAX_MONEY ? n : refuse("Enter a whole amount in rupees.");
var seated = (t) => t.players.filter((p) => !p.gone);
var canPlay = (p) => !!p && !p.gone && !p.out && p.bal > 0;
function pass(t, from = t.turn) {
  const n = t.players.length, at = t.players.findIndex((p) => p.id === from);
  for (let k = 1; k <= n; k++) {
    const p = t.players[(at + k + n) % n];
    if (p && canPlay(p)) {
      t.turn = p.id;
      return;
    }
  }
}
function remember(t, by) {
  t.undo.push({
    by,
    pot: t.pot,
    round: t.round,
    turn: t.turn,
    last: t.last,
    players: t.players.map((p) => ({ ...p, got: [...p.got] }))
  });
  if (t.undo.length > UNDO_STEPS) t.undo.shift();
}
function pay(t, p, n) {
  p.bal -= n;
  p.bet += n;
  t.pot += n;
}
function remove(t, p) {
  t.undo = [];
  if (t.turn === p.id) pass(t);
  if (p.bet > 0) {
    p.gone = p.out = true;
  } else t.players = t.players.filter((x) => x !== p);
  if (t.host === p.id) t.host = seated(t)[0]?.id ?? null;
}
var ACTIONS = {
  join(t, _, m, ctx) {
    if (t.players.some((p2) => p2.token === ctx.token && !p2.gone)) refuse("You are already at this table.");
    if (!t.open) refuse("This table is closed. Ask the host to open it.");
    if (seated(t).length >= MAX_PLAYERS) refuse("This table is full.");
    const name = String(m.name ?? "").replace(/[\p{C}\s]+/gu, " ").trim().slice(0, 12);
    if (!name) refuse("Type your name first.");
    if (t.players.some((p2) => p2.name.toLowerCase() === name.toLowerCase())) refuse(`${name} is already at the table. Use another name.`);
    const money = amount(m.money);
    const p = {
      id: ++t.ids,
      token: ctx.token,
      name,
      start: money,
      bal: money,
      bet: 0,
      out: false,
      gone: false,
      wins: 0,
      streak: 0,
      got: []
    };
    t.players.push(p);
    t.undo = [];
    t.host ??= p.id;
    if (t.on && !canPlay(t.players.find((x) => x.id === t.turn) ?? { gone: true })) t.turn = p.id;
  },
  start(t, me, _, ctx) {
    if (!ctx.boss) refuse("Only the host can start.");
    if (t.on) return;
    if (seated(t).length < 2) refuse("You need at least 2 players.");
    t.on = true;
    t.open = false;
    t.turn = t.players[0].id;
  },
  open(t, me, m, ctx) {
    if (!ctx.boss) refuse("Only the host can do that.");
    t.open = m.on === true;
  },
  put(t, me, m) {
    playing(t);
    if (t.turn !== me.id) refuse("It is not your turn yet.");
    const n = amount(m.n);
    if (n > me.bal) refuse(`You only have \u20B9${me.bal.toLocaleString("en-IN")}.`);
    remember(t, me.id);
    pay(t, me, n);
    pass(t);
  },
  /** Everyone puts in the same amount at the start of a round. */
  boot(t, me, m, ctx) {
    playing(t);
    if (!ctx.boss) refuse("Only the host can do that.");
    const n = amount(m.n), who = t.players.filter((p) => canPlay(p) && p.bal >= n);
    if (!who.length) refuse("Nobody has enough money for that.");
    remember(t, me.id);
    who.forEach((p) => pay(t, p, n));
    if (!canPlay(t.players.find((p) => p.id === t.turn))) pass(t);
  },
  /** Move the turn on without putting money in. The host can do this for someone whose phone is away. */
  skip(t, me, m, ctx) {
    playing(t);
    if (t.turn !== m.id) return;
    if (t.turn !== me.id && !ctx.boss) refuse("It is not your turn yet.");
    remember(t, me.id);
    pass(t);
  },
  pack(t, me) {
    playing(t);
    if (me.out) return;
    if (!t.pot) refuse("Nothing is in the pool yet.");
    remember(t, me.id);
    me.out = true;
    if (t.turn === me.id) pass(t);
  },
  win(t, me, m) {
    playing(t);
    if (!t.pot) refuse("The pool is empty.");
    if (m.pot !== t.pot) refuse("The pool just changed. Check it and try again.");
    const ids = [...new Set(Array.isArray(m.ids) ? m.ids : [])];
    const winners = ids.map((id) => t.players.find((p) => p.id === id && !p.gone) ?? refuse("That player has left."));
    if (!winners.length) refuse("Pick a winner.");
    remember(t, me.id);
    const pot = t.pot, each = Math.floor(pot / winners.length), extra = pot % winners.length;
    const table = t.players.reduce((s, p) => s + p.bal + p.bet, 0), badges = [], change = {};
    for (const p of t.players) {
      const at = winners.indexOf(p), share = at < 0 ? 0 : each + (at < extra ? 1 : 0);
      change[p.id] = share - p.bet;
      if (at < 0) p.streak = 0;
      else {
        p.wins++;
        p.streak++;
        const earned = {
          first: true,
          hat: p.streak >= 3,
          big: winners.length === 1 && pot * 2 >= table,
          bold: !p.bal && p.bet > 0,
          back: (p.bal + p.bet) * 2 <= p.start,
          five: p.wins >= 5
        };
        for (const b in earned) if (earned[b] && !p.got.includes(b)) {
          p.got.push(b);
          badges.push([p.id, b]);
        }
      }
      p.bal += share;
      p.bet = 0;
      p.out = false;
    }
    const names = winners.map((p) => p.name);
    t.last = { k: ++t.wins, round: t.round, ids, names, pot, change, badges, by: me.name };
    t.log.push({ round: t.round, names, pot });
    if (t.log.length > LOG_ROUNDS) t.log.shift();
    t.pot = 0;
    t.round++;
    if (t.players.some((p) => p.gone)) {
      t.players = t.players.filter((p) => !p.gone);
      t.undo = [];
    }
    t.turn = winners[0].id;
    if (!canPlay(winners[0])) pass(t);
  },
  /** Add more of your own money. */
  topup(t, me, m) {
    const n = amount(m.n);
    if (me.bal + n > MAX_MONEY) refuse("That is too much money.");
    remember(t, me.id);
    me.bal += n;
    me.start += n;
    if (t.on && !canPlay(t.players.find((p) => p.id === t.turn))) pass(t);
  },
  undo(t, me, _, ctx) {
    const u = t.undo.at(-1);
    if (!u) refuse("Nothing to undo.");
    if (u.by !== me.id && !ctx.boss) refuse("Only the player who did that, or the host, can undo it.");
    t.undo.pop();
    Object.assign(t, { pot: u.pot, turn: u.turn, players: u.players, last: u.last });
    if (u.round < t.round) t.log = t.log.filter((l) => l.round < u.round);
    t.round = u.round;
  },
  /** Close the table for everyone. An unfinished pool goes back to the players who put it in. */
  end(t, me, _, ctx) {
    if (!ctx.boss) refuse("Only the host can end the game for everyone.");
    for (const p of t.players) {
      p.bal += p.bet;
      p.bet = 0;
    }
    t.pot = 0;
    t.undo = [];
    t.open = false;
    t.ended = me.name;
  },
  leave(t, me) {
    remove(t, me);
  },
  kick(t, me, m, ctx) {
    if (!ctx.boss) refuse("Only the host can do that.");
    const p = t.players.find((x) => x.id === m.id && !x.gone);
    if (p && p !== me) remove(t, p);
  }
};
function playing(t) {
  if (!t.on) refuse("The game has not started yet.");
}
var isBoss = (t, me, online) => !!me && (t.host === me.id || !online.has(t.host));
var member = (t, token) => t.players.find((p) => p.token === token && !p.gone);
function act(table, token, m, online) {
  if (!Object.hasOwn(ACTIONS, m.a)) refuse("Unknown request.");
  const t = structuredClone(table), me = member(t, token);
  if (t.ended && m.a !== "leave") refuse("This game has ended.");
  if (!me && m.a !== "join") refuse("You are not at this table.");
  ACTIONS[m.a](t, me, m, { token, boss: isBoss(t, me, online) });
  return t;
}
function view(t, token, online) {
  const me = member(t, token), boss = isBoss(t, me, online), u = t.undo.at(-1);
  return {
    code: t.code,
    on: t.on,
    open: t.open,
    host: t.host,
    you: me.id,
    boss,
    turn: t.turn,
    pot: t.pot,
    round: t.round,
    log: t.log,
    last: t.last,
    ended: t.ended ?? null,
    canUndo: !!u && (u.by === me.id || boss),
    players: t.players.map(({ token: _, ...p }) => ({ ...p, online: online.has(p.id) }))
  };
}

// src/files.json
var files_default = { "/sw.js": { type: "text/javascript; charset=utf-8", b64: "H4sIAAAAAAAC/41U30/bMBB+719xeyEOahxA26RRdRNC3Q+JB8SGeJj2YJJLYtWxM9tpVwH/+85O0AKo2yo1ce++3o/vu3N+COeN0DWCbxA2aJ00GrYNaqQfsDM99J0yogQBGrdw20tVzsEZ6Bqj0UEnizVITygOh/msMNp5OD87/7yCJSSFsGXWGaOyzdtkMXo/frlYfSXv9xlAwvNkHt7OKDOcWqFlhc7zLd4+ngdPZbR3eXzywrmpUWhvdKaElzrDXz57fXSUaWNbofjWVNXJPuzfcJWsvUWcRN3Wjf9P+B6oDBTk4Zkdvzvhna5f2N8cv7CLrlOYedMXTRYs0T/7sZjNHKqKi7JcbVD7C+k8CWdZIolnoVQyB4Tle7ijUMi3Qvpr7aVihSgadNx0qFnUKuUkv2ZFABch3plSLOrEW9GxKtiD/Ff4syc5WDWHuxjkFBKLYT6Sh5Q+QxiWBnwsza1ld0N5pa4Z+RezB/ruKVoUXm6Ex39UvcadYyn5AIZ06wC+tKaVDjl1zda8kspTSB3r5sSF9e5G+oZNJjJJ4eAANLxaLmEkIfQa/zOmKlGhR6ZDa5OEk/4KJTGOoxKy/dNhfgiXokZ3Sqz5rbFrqKSl0ae96buSenQgrJUbpFUSGyyhMN0urh3QrCipkQOxY3e+IeYAlSOmJ8gYLS7cHi4r9EUzJXJYPUtrh9wOKi7ILCtglrfoG1NGJpJPq28J3N9Hua+vLsjbW5VyY2UtB7KUKWjEaQpHG4EjiEtdqL5ExxKaWJknaQoWfW/1JJMpqaSQR4uNrIPaaazIdUaXUaJYOrMppyx0GMgeBWmj6VlpnfCNFi0+0TmPF0oKH8arBU7jXRMVgkjos7RPMthxkhu62Sh7eFGXj5U9qvwbclkAmj0FAAA=", gz: 1 }, "/": { type: "text/html; charset=utf-8", b64: "H4sIAAAAAAAC/6193X7bxpLnvZ8CphwDsECIpEiKIg1qHB+fk8zYTn6xZjwzWs8YJEEJEb+GgCQrNG/2aq/3Zp9lr/dN5kn2X1XdQAMEZSUn+RBJoNFdXV1d3114+fQvP70+/7ef31hX6Xw2fPKSPqxZuLgMatGiRheicIKPeZSG1vgqXCdRGtRu0mm9R3fTOJ1Fw9fhemIt4sur1Fotl7OXR3JZPbUI51FQm0TJeB2v0ni5qFnj5SKNFujozW20vl8uIitMrfQqssbUUxqOZpGVYLAosejmLL6NuGfPisLxlTVdL+fUPF5by7uFtbpCI79WHO82ju5Wy3VqDHYXT9KrYBLdxuOozj+8eBGncTirJ+NwFgVNTz9Vn8ZpMF4COup2Fi+urXU0C2pJej+LkqsoQr9X62ga1KboPTniv/44SYrN5+EinkZJ1lj/9u+iUXav8EQ8JvxIa/qeHNHfevO05a8Wl8W24Wo1i+rp8mZ8Vd99rnxXP2/gCCicR/XxcrZcG2g6mPamo85Jqe18OYrRHwCvo+f6OFzRKhmP3UdJ6RGB4M96kGnKeIyJ7mcQBT3M6zJ8cvTC+gn0crkOJzEaWatobYHsomhhTXFpcWmlS+vuKk6jgRUR6aVXdDGaJZEVJ9ZoFo6vreVamvjW9/w7sO6XN2srvVkvPCbSu3ixiNbyfR7GC2t0k6bLhfXi6El/vVymG8YoaIrQ25/RvhjU61i2/kFjhH8n+DW/SaP+QXvUnna6+Jksp2n/YNqYNqfH+DmL8bNhdVdfrGYPfw6aYSvsdFrt7ZMXm9HySz2JfwPg/dFyPYnWdVwZzOOF0HS/sX1Cu9gbLSf3G2wSDN9vNhrfbZ/wlXm4vowX/cZghMldrpc3i0n/YHQ6GU9PBgx4/zZcOwyvOyC67ncaDasJWI6a/nHH+mt8mQKjXnKfpNG8fhN7SbhI6km0jqcD2jHT2fKufxVPJtECQzJqsM9WN+mGe4sXV2iaqrH0L5kJQSVTohW8Sfqt1kqmpubRbq++6E4345t1gi5WyxgksWZYQS3c7qRRnN90Oh2swgmRQF8mM5CdEY6JI/VpM65uZiH9GKRrTCjm6/x1ulzPLf84scY3o3hcH0W/xdHa8Y89/8TD36br5UNZfruTeDw3+bpcheM4vafnNeB9GvQ22mSd95n9OP5p192qJpM4oW0y2ajn+357oOY7iabhzSzdPulPl+ObpH4bJzGabpY3KXhD1D8GwSTLWTyxDlrtbjfqDdSd+nI6BfvutwiHF7JCnzYYaTUL7/sLMNGn8Zy4X7hA71dN76rlrTJ60Vf8xc2cV7I+Defx7L7/akEr/OMcgKZe7dUa/NR6H67Xy7uaSRrm8rSxPAyRJk+/2VL9b9LoS1rPUXOzwiYeh0m0feKDDZgEPZiHXxTNt3sNIhQBNbxJlwM9reks+jKgP/VJvI5ktbE8N/PFYLVUqwxuGtKKlMm3TEIAgfb7xrhs7BUhaCY1g2I7RGslosaWFnRgG0f9Jv8EhP0mBojHGz0lXNZk39vppIP5ZxQtj9MKZvO+XMeTAb5B1IGXzZP+OKJdwiNYye2lGqXVzEfh79N4NpOeknS9vI76oLo1Hn1Ns1PXFNJb+ictJfh6n1FiXvwVW1OuYly6sCksyyWeoZmF4JGLEpj/MI8mcWg5K4i0aJ3U19HkZhxNIBXUktFPd/PCe9HvjyKQSkTfwike3mAzz3krl4ja3Nklcgd8l7HGScPASUMvTgG7o9lyfC0U6R1McGcTY8vJmPIN9ApplICYrAnIPyU5w6LAGkUQOhPRZEQ4DaDlzO6tjOgTaw5K9LCLrTi1kjS8B++BIrZCO9F2EhI2fnJ9v8mIOBxhXEiVQbygTd4Y/AaynADwenOHrhXLrEMGQm/hqW25Oyuu6FDRo4kW+bFLkcbOoKvQrLQsdsbxejyLPNkwoevxbFch0ZbV7X3nDvJVY4RZrUYCJCWg30UdHMyKF1NS16ArzgD7glEsMPcX6VV9fBXPJk7T3cwiCM9686TBTH6FrwRsRduWu1nzbKBe6cbN7neQv6Ha1yMDqvrkZi3gtbqJeTljKxlcIFYgPKmC71jD19UjtnvfVQ1y3CoMEhHV1U8hQ/7hOrqfrqEnJUJYG9KGDVnC34gAnXqrs/ri1Zv461paxLjbdFnZukeNCWm6LZhyx90WBlzHSbR3vH9ziJO5Ay2xGsVnoYCpZ/c0GK2jECrVBnS0YQggFhrHpU5myzDlFtmwkOf1E6wvITvFTb1F4wVLGGY0uwyGec+x5sOG1mDwZegaBSklZIRdfR1FKwvEHML+mLIauFim2M0htvXVch5ZI9yhDUoCSzHpOq11tLh1knAa1UH2YZ03Kl13DRalm4+W0APmlU/ILdcU1sKDzKGAwDEviHVo7Rv2gXG/9biCoQgEbtysdqFodf8+KLq/CwqfzbNNVU+kTf6OnnItmvgnWPVyNoP2dxXexhD0zDSVJkpGynWc1m+g6kDdmYEhiLwoXwCSMF4azmZFSbiHQJvMZUt6bEmZoCZaEaD10v8z+RrU3CHi1aNb4LyLjVI6sotqNoUBxSTJJGDe+CDGoIW2yrjJ9aDtk5dHyjJ7eaQcCYTP4ZPMYlM0Y3RDOy5c53JDmaPewXQ8nYw6VrvznUedW70OhIaWbPV7Ufs0JpjmmvqPIJNtBzUg8Xjqhf5pgOOP+gfj9vTkJJw0dBuLIIY2wQopL5BemlxSEUO0/BMlqEhK0UzuYJqCUx+kdNUixSJ/gjmY1akWbdv8kaKc2pEETb+bVLc+rmh97LcAjw+V3If6Wga/0ymbNtDye2LaFOaj0NLc5GQ1noXzldPGxvKa7ds7r9smESCKuN57gvcyteyS8rFJyqI2w9K9CidQXEQek13soq+Fpl2lmxSMPd54hrHXLpmQPQ3O6Hcp8hU6eKttANywRD4c/NdNPL7eFPRw+lPH5l6RwKqL+ZEwwcKTs4LYc9oehoI94zS85nTtukyx3UrdeHdT84h692bwbAvXL0IYZnVo00kSTYJ0fRN9+ub00TVIJinNBYCdZhaLgk95ZfpgDetUKO1RDK79+/lbN+dxewmExrd8ciZ9i04MXJ5UaAP54nZZhaR+Z+Eo+jb7zjvmGcj4J41iL5b4ReQmm7T76Zj+be6QYA6WWn6lrJtYK8xa8ET+JteEsVXSdZqG0bOr5pvbIp+S/2VTBl+gOS6KIkaI6WoiZxhta2yQ9H6jXEEkqychhDn8GCJZOp2HaKOlvWWDHYatWXFx0X69SdJ4ep/RblnuKm8CK0ENIjeD3yo0d1u5SdRlt8pBtF5vHvBEVbOZ4rR4EnpazaaSYTSJJSTvw5OAXIfFP4rSO7IrTbocAXRa4a10Y+V+HFmUbi4dvYPZcjS6f1hI+qP4cpMTSU7DdGv55Ru8nobL57if2Q92eE+T8UxDqJ1YxvbOE53sAdlue3bDwyKjwBrgES1MWEnGTC6VMFLuuhoAdDPHc/fewXhJphI5S+Eos0jKWAUnW+5V20rbWZSSOU+LT8P4zV40z6ESgVQtg/aIn6Ls2OwFWI0gu8twvxG32hbuGrum7NnKGpLt1CpIm61c6wtnMF2VpOhjA1VoZyXxyM2scFP0N5esRPbn5PQoglw2wZ+umj7KJhLd9ffbP6amy/Dv1WK3B7OMzkxdjjQ4r9WCLnfaJV2uTFuNbjQvKXiyJQ9mpCx4B+l+naFKWZDHMltkdhfGaQW0olMYm7JrMP86+1RyTZ/WD/EuLfzLHCJbmbs1WoeL+zsQRVTySLeoByuZm7aakEmZExgEd1wp2Qj0YZnfNg3wxQ3VMyWp2irtqviHP1lmSoPhv202K31yZUHOklUFCHqj08ZpuKUO/ZLl15yeGhJXCSu5mNGWf7kmfiXbl3/sY67f9oibxiJHXECOScLBwJoVTxB7pVFqcLXcgjAmYGLDJ5b1chLf6pbwtdUsVnPFzYkAJ9Tc2vBlPHx5FJc/jvAk9yAbZPjyqsnD0M+aEdKG5docvlzxPXhN18vaMItaE1Ek1eHol0eroRi96LsEKEQRoGLpNfw3ii2SpvqShRMPs0AoF8x4Fi0uEbCuNVuYFjjIeAnmHaUIkC7Am+kZdT1cxZDooCrEuIHXpGax4/9qOcPgQe09tQQwMiDBYgzNIsdy/vt//l/XgICv1kRezsElMOTNHIxzXIYEIaWahQW5wXfshXwYni91xYKkpvCdY10QCm2pZsGvQkHfWUTRelm6IaGPmqnQanq/QhP5UdNolNhrfCnkMSb3Ieb5mj+tUNIIXh7JQw8twd+WqW5uEUs8MxBBvwuL0anEQHkZKFMCkhpeoxpcLdFsBvf9+BrZAiFCzaXlefX967+8MRCnpqwApU0lE6RgSm34j/hbmlqOVI1zFpq1ihssiqs3yU5b5ejJl4R8RnKH2DM9QleG1WvE7cDessd/lO5yqPc/Np4tMygZKUHth3iCEL1yPaXxqjakKxUoWGXcABwLMIYqKUJ+/owNS0EU2rycYDKR7cpdY6++PAqF9F4eEQ+izAJx7u9wI2aA2eT+XE60Gp5nxMh8RLEmFtiEd+JIj98ZPNEaFuCWoifTNXSXSWKgrsSkeCSSydmmlb3KklmvCqKlQW0FIZIyQKsyBkiW1h4GMqfsGVzpt2j+lj6+QSDGDOXhSyzrB9IkrEvioiWKAI3KApo+R2r4oF7XmZ6eTkfeQXg67k0nVrul9LoTxKm26nnDOOpp4+h41JtORw3DQUhRDwu+usxByGbc6pvug4ftOlNRZZPC0gYi3HMtQ8s4Fk12tIQ409rQIzxTyipo7TilqDXxujrRR79wN1PyNHBt7YTejbMb2kDrVAXnMOCmwr32iDi+iT5uwYrlDgqNWxn+WhrGku63mwlQbZ0aAWUzB6Sj/Ls6EST7Xcgn2fEjd8kRSyq/8hK4L3qNeeI+yjnLCPR/2ewgA5t9Kzc/bqq8cLSkgsh+86je1D3N48mm2kOiekO/m8r1MKOfaGiNDHpkFT1P22DjuIxq1v2zi5Cd8SqJkwHnZLEZEkGbJc1dD+Av5o9yNnZ2xlZT+YW7KE0GFJ7P5ICyDw0T9tiIhYvbeidqziYJryaUcKtucRhWAtKk++fAF8wCscFIH/ZOYYKRd83d5i392XJx6fnrY6vyaXbiFO/yE+YKnOZji3HzLfPF3K3kJCUbRY2wMR2zYnUKRjkS4uXfGc4slem4p9r9Iaf0vifVdFTLSWfSm+iV2+xZHjKPaEXoUxZW8N8kOvWOKaDR7HJQO4QWN07rHJwHD60Mt6MXj/64DydGGN4wxpuYYsZcK1J4Sj5KvTELJF6R1GFwGBVdt7p7Ik8GiZeDVW0fmv2+x/w11v8x+K3AieCgnZujInf3pKeA6GQxteUrXgcGu8BjiA5xOd3dVpTi0MOiHtOacps922M6MzJrpvGXaJKl05xWIlpg6hj+YHZ6lxy7J1XOv7IzmB1/Jw3xFR5RN3nOZZ5OV+nkXof3m13dgJlulT8Gj9xdLQteEmEjHe3v/H0pfqWUvs4eR4sM688TQbzM9YTzS1udirmqmVmcQTZUGaUHSLmgpBH1C4mQ6WZvvBB602YPAribzeN1ok5VoO4k72onDFdwfehAiDh2j/c7ditCAhiBZ6lDWWrZHkhzFTeg4G6yNIKSWfZdey9BPhCabZspcaQOUzKrIVQPkCC92RXXBmQ95cWqiFpaLIQMMc3Zkn9cR5BRKK0yD4yK8NnNsW2WU2x9+H9LCUHK88m5YvviWHAJwA26DLFYJSaSc8VdAfKvjggPzWhavztwxFG84v7vPZzi1KkKlylmRmug5I6xHj3wT5niJkvw+UaW0VbhQhITOTzAf8QR3v6md9vikGOWtr7jxJRItWRAfTMbsjN4yPCDuTfuRN5B1IVDv2s49FvfuY8xRXbMNkzJMgOLhbBXTzPnUqhA5Q2OKqajPO71Vvtb+ZdMH7koh4O22UwsmbEhv43kOqTFlHL7WLTl6XrNzne5Etfr7MskJNi8+mnr9qqYDChLZNjNE2U3TyfTRhdBxW/Yzas1aHb4QhJuh5JP/LhUHHmUTONyagwSz/Vt8dDvNMB9TixMKm71EiNf7CAcj3fbtAtNqiDXLWEkYuEhIJe/XwuTGVSFTfKp7yTtNChp55iSdhqct1ktrE3kGI4FldSDKT8i0LvHes42QtvI6TAZbFcPYq3MuREXNeVcSxwgZUZH+dnjcfoY4V6Q6cKd1KUeETNdcPPMgAr7ch90J7TFW7uaYG8vuP7dcvEII4ia7hpwtCpyq2wZtoqcniNOJrmpBJVursCedPMkiIbgRLJNZDc8OpeiW1xUBpG7sCRht+gdyO7l6fhtIx1fbMxFVEovYm7MdMuaxgPglEks69CCv/BRboTet3OWWsVEtsxF90DS0o6ULlNU2UOV84cVvH5+Dyg7fmQiH0/3z4lsUk9GZN9YKglVGuIFYJbli0pK71XIiT8znMju8LID/5LjZ3+q/z6LsixXtXIch0JnHPGa5E50CW2wr9/jWCKcTZxETn7cG+oDB3UsOpP6/fJLUKMMsFYb/+GGnKawxrh8Cqf4fVDrIZAW1I79Tu0IHnvY+hZGe9fyO8hLHPvdets6rnetLkmRejfp+Kdkgchvq/uu2bN6t/joQEu46lIXRxh7mLvTr1oM/nox4QBEa9/8liucGy7M78MYh3OShyaTQXtita+ajdtO2LE6kvBWb+LjN9zo/HBMoI4bFn9aTf6LnAur866J21eF23V1u863W9iAt+13PWDiqvcOPTZ7V+2KOe4sJPvNa3ksc8XHTfNA2JhDclkcbPgzn34eqRYKM2DENfW0ETQrhUMz0oGxVqMrleEUCcTAeN4bhtGrItDTgK8QMKNoJiK8zcZOcIVnES7G0Yxi3vS5iw4TIVGqoDMust1bM9vjphnCZ+hlKLpM+ygPsN7Q8ehHBpoLcdOf4M5aW+EczKG0owp3ClPFKAgCsur0iEAkGCStL2HQbK9CgwYWiqtkXCHjcy8rAFNbFgH/Z7rymI3SY8o/nbWt9jt8YtOEHaF4/stbh/5vXtWrCN3ASHJNwdSfAVjlbbDla7o9vi7RRWlOeTzujlD2BkyMuXYlNRlf9/VCPoXasBC939krJCZ09gCdNVteFrH5CwdjwHtgypucvoLXCybuj/8A1zcAYk25tnNLDTTl7Vgx4zxSu1BxdY2zMm2p3Ix1VNufJkBUhdg/kdLOiu40ho6Ctq8mE8kD+fYDkPd44D2kPknlVZkosjXS0VeanxF6lWXaZKe9cy+Z8jnEC4d8SB4f6HUNvwObovRTif1e7zvzvK/op40Kt5XFf7Ajdk+37xzvFfAuSIZ9MgwwPlGEKN5+7WprPtnnWOBkDX2nbNB2igf45KjS/gN1yjAzdCMZxxhh9wBOr1E+BMWJ0pJRyKrpbk6tCt3wPIsB5FZ+OFndfzgnVDV64KA03EESbMMB4t+dirtP25OsQ4uTBA0F20x7a+Yeo8l4EkUtctlGaUWqYlfZBI8yHSmWYO3aj9q9au2zGM3QWUa3bJLswkmwDI3oY6+kZtP9Ck+qZEpfIhJiRnlbiPIOqjzBW2pqBjnbxWgG8AXS3fw9+QMqf1uQ8sBRS4oEbGm0XavsgUPj/MBD1gjjqcIy5oTGy7w0Rs6WZnGCdsS8tLcbDeFFK4ZZHl6/we/I2M8z3HHOVAqNqEPifWuCCinxLLHkJKKnFjzhA+KU1KQqneDgqXjaKhMgELY3soVLfvVyHjHmVjjgKV4mYQdQMJjOjc3Z2Ml5ztwH9YLns50dzvsDKR6oLxDhtK0GJzv+r39KDQA96VrNFBPam/ViYwYwcq+c9i2SrDabyIUdRsF0uOuBzPI9ym5IEt16n6rwTSEosntOTcogOIbgO2HJuCl7bjoGsXeMQIVyGLc4JrrrCqSTe2zFbwynSE/lUXfVPZMnmBFO/WzJl8Aoy1wqhTWnvd82vXV5nj77EkvRFfFlZV10VBcclzGadvn4d27vi5AUHXFWUAoR7RnBVp5cFdV0qei0J4dNWb70jJiyBfNXEuzIrHhNWYtVGYnDj5RxuLZwH4mmlyHlGkrxIM695UIQYv3jDPzyBqj1zYw6UbtS08IimHiyUn9KMTK4aGrD78PJJTQLqnNENgtBqjsBd3xcH7AGUlHf1VxvZirn8ZI6uKFCYZm+R6gu4jwdzSpwnv4BnNMzkgqZ29ypToJUdnRpLdKHF6PaLAURTQtWaTr/YzYpadLkO763VAa1aY+Ub1baUMNz9v1UWJuGj2A3OTMlI7xWTpuWRZP06wrjLv1GZqjZ1EzRLOcfm+0ichCR+Uf+NQuwS6EtTDg35h4injC5nlRQT5hWUo8mFL7NpCDoCFfKHbI3JZVbLXadHvsM0vC+Nqy0doxpyNhMFWKVkiv7Jslsz18iSKUFSbbFpe/LJtfrRxHSUio8HKYkT7ls3E04K+bGw6TienrDJ5snVO8ttZ4FcTCEwwG0ukj9yyh9M4vo6/f3P06c2PXeBxfNhtdqeMcNrwONrNH4NOAaNRH529c3NGnQyh2kWN8SuWs5bz3rF4+Y10dey+kNfCEsCVx2VIISoYfcW9ggo4irYWg3JrQQAevDm1fnH4JNs39hf2zan7yWfPHsjy38Osavt/Trl+xSu3Dplxb+vKXrnd3rH4/1ze7uzV/4pm6xHSh4UIcwSAKkDFPikpO4PpRV2sLO0cXzl8Oa/eno0hsHQ/v5gX049imR/zV4wKvUabiH9sB2dT/rJFigGdxq9uHCT5dvl+TMVt3a0aL+43vb9ZJLauUsho0z+9DuL17i87//1/+2+7btHq4T5x08Oj6iu87CzXoGMoPbYLhRv4L3jFxHdX1rQozRvf+REMjo7+vXhjuAboRCdZY848fJj1CDLvH0wn3+fDEMGvj7MmhGJ2eL/vvwfYaVJIVkCzagGufahTF6v1EdzWhaH3A3vIyIqH6EDoYm23EIHcxBBSbVbgHK2G69hDrwbqWL2yCgy2eFPtYRFTdS3fQLtxLdPTrIB9hut0ynzFC4tqGHyjchTtpQfJKKJEGW3ls4+YLafdMpbfOc+n58/dP7YPNkiohn1LdzB1qzJV7ksU+OtK72g1tyPVQ/c2davXlswbtcPxbHc73D3nTyoKMDdVG5nn3yOuPPCV9riTu68VvNotJaVF5xetJunha89OShZlBa6KNFPanPjt8DNOoa/xVouj4lEBFALf+YR8E9lHk41u3q/KQ56KTbbmBQ23tCOdBFXAj8Mxmh61NC1gn31UQ/xwxHk33ux/rOW3qoR1dn9W4+eWlSV034yil1OuMr9aYJ0LjRau5ggR65bXb97t/R8aTXiWSmMJTuFuZUW9bJTFykbZrB8Yyj6lbvbYvu1AFA64f2g0CWewCwxSfU6PkTbUIUHrhqdv+lVeg+Oj4NG7QoLy/1pRaIY9ooBnjo/BdFeJoMLId5mrRG9KDRjDGhWnZUq+ZOqyYvb3Wzo0tGGhVtsysBaEn7ZsUMqpo3BSJ6pFGB04cfORE49+O1J3R6xcSifp3S38KVk7F2iWsHeUv9IuppU0urrYdZsEdZCthh0NOwywg3q94RurrGRVX7DpEx0pcLl+nAlr4Ocsx57e1l4Iy8L97MDYaf2duv/axxLXf8P9uMtjXr2WZ29lnUgnhecnDj3rb2uW/v+qzt7fDZ5stW/P6f9cCXcXAdDHHJsbOogu0Ri7y4/uRt1G55y8eBbE/xzI9wUJPJHV7bnnAOXEnsLR7JJNbl7H51FTip9xvPiELXFmbQwqreE5i/YSISz16Mr5ak0QBYquZqJJlCP65OhVStEj5YB8aZkwR09mebFLOkvmmakBIjsn/6fKLSQzGuO2UJoZAeigfjFmk2OPfooR7ZOP9B8oQq9GVy4/tXf/nbGxIc8TpJoVv8lT6pI9I60B2XhOWbYijhMg7Hdo+jBn3rjE9H0ym+GXyDWLxwWSVXTiz/tC6Mtc3RWMVeiRe1TojBEwcUzt/OOaDivKfE++r+6W8FfIDMPnlPrkIC+YeQ6mji8KUC+RgWDc45YpEJxMlpb9pgYLEhe8eYAC+ic+y1Tv2Oi14QlUAv38eXXHrZ9mrUyVU4k4pnbALYiTJl0E17dDydkPJ10Jv0jmn20iFrSHmnMJTQq4TUFGDssLEul7QAob7xDWwK36ZQroiHVvsK/LuprtLH2+OG3Glc1U+qsER+GYDyGmcl6asCBklPC2tC53jp7DxmW42s0srKUMdYOETcOiLE8O30X1rNH5qtqtGnCHDRIsGTYtF3NXxH2d32AxjtKGxmDOWHN/8a2AQHVBGhLcHKbZOJ6fjUEl1EMHKL2oi/2fpZ3i8BVK7lwtU658XC8yJv6l1+CngfEHdYBc7Yu+PtrWf+bIOBt3puzzbjbc47zV+acT7b3G0fYJDYv5altMmMR7UR4QSPWi7OVg5hH0iguR+unMjr0sfUg15+2ae70XHUiU5tuY6fKFoyhfpP9zOV2ZY1AFJrOK43Phnju+stDh2MYEMr96iUH3RJ7PAotZG7qvEEP1w4I/apUBR6o0/BxYWtRKBBG588XMXB+nZItsfBuDMeT3pyNex1pq0xU9T4tNNt2J8+Abdfv+LW+HQ8mbTpVoSSvdHY/lSFjuMeoyNfg3enVvOqN0PaRueq3vvtXYt+13uzOl/p5ZSnFIuS2FW5Iy1JHtEKhl7QcPuN9s287Yjbas5PDdHuWHX4J/H+k2w2Euki9n992MwEAGy+EMXR7UMHV3nt1OLBxpgHDoh3TkbFO3ap2t8oLWu7PreOkq9fn2ZmNZWv88XlG7G8kSyDBCKQTiinS1UIgLyffCx+gCAfuMnFJ4t8RAn4C3I548Tw17OPhIvBwhD3pLmPXBG+QayWT7hAMsHpJHeDDaY2vVnIyWQe2YlmHsURvXTp0TldD74rdwMKEgSkQTTz/zMNHP4gQ/GwOYinDiHGgeFIj4qxpr8HyHjcoDVh9rWquQ57lfIg0fWZz9+EPLcYZrcldUMpizx8I0AVZ3JkkbfFR2q+4x4SmELj/3WDOvivtB/9rxQbdbLpTR00dzcAlmF/CsiwIPgeJ6/FmxJNXAFEjXYdsFXNsWRPvnIMijqqpw33qNdpuK53K82Y/TC0h5hTncF+4TTr+O/affHimOxyCuXvzvBWowJfAN71y6a7Zy7uFscC8hnN7h29Vre8WkGD18pYkKcMh5pWtoxhQJfJDP+eoIbAfD2jxHU4llIHZcixaHtvRkFGxFIqQbmHHDu2eYqRz1ooVYsIbMBoD2CRk4PYpz34gV3F9oLWcEa3dpHBfcgTlLEYhP6Xw9Bn5n/Uqre6h/bqS94pfK5ocY8WEk5Ak+aJNCntNlQAxwpFbo6HL8EIfY+yvjFSPRvJu8fde9zN+sUw9XwYgVPtYefCiLzbZi1boxIuEhRtL4/Ce8Yjn/O0dyjcLyhsiXzhZ5t7+lpvtfDL/Zw92/RUCXakaj7Qjepia0DQNXppbKGsZ4WCQcyeZJDzvkfYiUIldjFTod3x/EZHchWg2VONbxuRoSt76/qUQ05l1ugL1K97hxjlRjtqHOxycjuBhAdPOCoZWhSkRy1gekuD6EsSyFgTF6PYg8GzMqKXThSVP3Ns8uaAxYrV8vUrfJ3FTbwK0IgVz4dIFw5YEG+BcmmgnMpE9dC/hASClS/L8JFuCskBLozH+X6Aig6NrNPvOa4IRWPlPoZmjAOguoKyQTZ+t7DgDz6G+GGB4MzlbsJeyBZZxxgftaT5ioIZPaGVxNsvEql/AUUedRKwAH2qOI6rbDlhHYEHuKCt6wVlV+B4VR6qQiP46gtGUwrFbhGwK5HYkKxfna+Sd/ICPu/x+n4lTAqierKc/wvJSHg/IS7/Gacqe6/WSIBEySvX/QSuvXJGwXAEVqF8n7juIxjI5R6QXWA3oKH5pEU6NvEwGTkpjezxR2arxhzsmAQy5i9vP+A8zPjqZ9RrmScOuSMJzXRADFddmUZK0GMEAPLP9DqC10C74/rJDC+SgVzpoG8WzucsQT0KUMm3O4TN5RvHkWxE+W1vBZMsCS4+wVcKbPFdUL98AV3CpzkJkKEBkXN0ZJ33c2sL+DbXZEZRuoTKp8cpL2cd/1g6wgBSkSoncOlHUCvWOvaQkGETpygGOIWyS8EZCzILi6B2MRYZQ2lHKveJBUb3EqfkailUANuEBeRDpEzwIE6Poirj5epe18ZOJb8ZftpQg56SEpTMohWpZgt668+aMxiUknOJGFPApXJyK2V8fbNiFY49y+pq8I8ffnoPisAZfadMdvIICES7xEdnPq9MEHCRn1GfXdbVfuzMyR+JY9zJbCMMKj07LPSfjr5+JXAV87IEap4AOWIGdwlICdKLAU2YipGS4WzCvq36hlclCmf9EZHcbJuDS48DDsLHXSLUgcejJGh4aYxwJD5H4IX4QP2W9SRoGCohpaE5Y9H/KBDqkCKGqY8HqosBxawcUylR7TZc1vwcA4CtODwQnqVrFEhYQ6V1aFTVH0Gl+PVdcIfzlwLo4A6olv6MEWRIgelxYxB+aZwdPYgGC2j/foxGH5jA8527xNGWeJHHSP7jKk1XR559lyDiYuO1SPERU+QRwjvU90DQ9xfQryimA5P8LOsOhdEIn0IDd3uX8wqxyqViNrSMO92yFslLRnEOPVPuFRPNG9b5yWELllNDkxWl+jl37kANb69IyLlbCuKh0VbDiZzCBIGUIJI+76As3yUaezsAkUrto5BaiC2BPUM9qqaaSugRx9hj0tzNB+RVZsxoCCXkWVx4ubULkSaXqrW/0xSU9TgQsgfyNOkQRXmZro94BwU2Gy9aL17wBA4P3UNR8VnUOO6LNiFLbW3OnSfI75IzUEs4uYdYSYk9NI2dxOieM+xP6QkIzw3Hah37/dJgtr51DhbGyR3iZpsvWV+xs/3MBLXdww/mpX2vYLwLrxXvwfiZDqR1psLeyAH8+nWHlppMS5sHd2qZNWCNsxGRf/OGih28RTZchJQ0x+aXDsU4d3CPCOniElyMYEWdjJ2WS66wqe8/yVHLxDXXKuHc5/z7gEwM292MbhIYSYSyDDHnZ4L4OVUOcPtU40x935a7mMdJwjuE8Kb4LFZOoWoebKhh374kzWe78zRfdjdlbUIJFI/wRlRZvEtroe8pgBlC+5xkncjvyRJSlvxL0Regh6LqVxDp0ZcV0t0mvvWaasTJa/DQGUhnFzIyLm1GGd8h/UIv668B/RpkKoeGgsmNGBTpSbYHHezXLffMPZx//VoWnDwTV4nJXTTsnSjKCSI6Qe/CsKioBp3ASEXS8+zVfLRPa2du4lCWneY4WsbS1rwlf8VwTt+eP89X0923QGXmTBD3MRBDQT889NTn/kT2zjPZywAKPtm5Hzw99+C2Cc4H54HqwcBwNWrOfZErJglrdHOnwClpfuc+aXBn/jWmN8j1w4HWD7M1AgDPn+MPOYXAP8/p8/nzuegyNsUkXHmG/0Lnp/fQOMgqGYqqjq9uDsLTqueN4TPK0OANCVoFMymqcsO/3g+zvE9v6qD18+dZPwCdrDyt68pApFfqapr8GB04iSZ9izXh3JQUx5qli26S+gsXg0dKY6nyJimR+SqyIwIzlqwUjZtVMHy68mmfP3+OL5Alz587K38Uwv2Fjyg18HUOMUezYKRRd74qBQlBIRcuGp98YJtWBmEhbquGS2hjYDAeAgkYSr3nRWS/k7vRGr+6oJBKi6KRyr0qzFKcSiQ36ME15rVcv4F67jgrLzZVVaaabO5gBF+C4RcBdoUP7omnNlT09fz56PlzRgHsLkIEOatgGSf2IT/g5VY5t6pzKy9+cdpgJ9c2t0Q4KRRcfraifCBtSCjrnmEKiEbPiwAythhAGm0u4k/RMWMiM+SmSIYO5pgsQEIdUTLPDJfUfJBdVpHRp3OlTrMYOR9kgkiJFc1II/I88DVMEssTKH+I6obVeladlHsYDkC7r3K16qQpwubg1tHPchHCdIB+HLfkNZsPsk5F2wQvgd2tnkK3SivONGWGm2qI0aepCFHBkeOOodwQ7wlGghtxmQAPut4JzY+FgXFpZHqUtcZFT6NrA4UQF6JkGOqduLGRYIS04rWjQtzYvxc2V+xFSINrZeKTfT6f3GeUdaV6TLAXWLHPdA0Yo+v7D/zKHHRn02tBL/i1oMbbSj8BJP0i0AULRur5jBjOma2KeCCYo+pJ2S6+Sqlu24BbFAgkaMGy32gl6FypRRmPz9hV5nk32J7J4vPJT3jyyDzGlJELixmzy2vi+kQdLn/bUW6Baq4uXCJj+zG1hu2BWgOFcQCDveGIaqS13cU1E3LJToJFdIZRDkVoDZ6Eyf1ibOVrSwmijhFImEB3ohex9u3SS39h+QDs/meuT4sU1/xNvlBsSAAjk0EG2X72btYzqr1y7YglQRY9ULTAi5UuQ6y6z8Nq2yckv6ZVugkcDso3xqgCxB48/w4l3qNzwONMfIyltoxjv6V358I3EUcT0UYy6583NJEZ6NF+hdMc6RuUtwL3UE9+iOhYNihQnGasUlgabfSWtIzt6VQCzfAMM4h4N6EyW3Tmvug5i2BYwi8GT7SoXpLkVYsr2yjTuvinw9PQLcSpOhAPK5GeIjlehw+UMuvou0Se6m7CWe2O4V+f3wfYG3hHH8YJMuZLv1w60hMF8kOLPO8uMLUJDweUicfgo0jNNADQdE+KIqrJgpwT8jayCNfuLAqBUYkacibJe3evkMqYDET808FebAIcf4F/MktXFZGvQiSmuOeSPz9By7x3vbcB+R8N2czeuzBFpNCruNHw+NYnD1nzwVv2RSrRpDyOepEMtzEZx9iBrOrgMdKZkFrrvOXdvdOImmxzl0aYBBvAwWxm6yHh3xwVmsmhyNuVzyVMsTZgTFlwCw/iCVe5sXFIv8xG5CwsEayoGWhFB0VNEQBqgzOOzo1SN2/36hSmNrBcBHdnonbGcAbc4C3fDt/pZxRCP705hYh4GtoPQmrzqxRKOlKqYTyY5Rwp3A/1WZz6ZEjC73p5Cce4za5uUaZwP4f8jtQ2UudMBT4FaBzW/8jHqCCjuckZEpymKf1CN2f2z6xvQlic4/Wa8ZRC/5AXFw+2JZWRrdoz+yfxk1I+ryhEZzJRLMahTZksuPFJq53fg09G4UK7rD3LzrDBIP5w/u5t8NnMWV/QYfkRwtwrQ8M8I1PL7iORGSMRz3K3VHTgGRXkGlKCb5RexJ84hLviX3p8Uv7ksmsosWeXMSkJIDsSlPaWBpOEr2Hz7HOhlAExLgq60xOcHgYumjffqjMZn6kXlRxfKoTwbDNXIw9Pzmy2EwlDW+p0rp9/yZqjSu2S758FTxLqHpV1BDrRB10NW+iC8PTJY0rzGgjxDiX6zpeDWw5i6W5YkyUdL4u4e+f536GTXSbz8ww5f/28Q7qM7ga6jwpa5bmpvgL20zX0/iTdwVUhKXVoCrRqU/YhYYN6pfPvht51R9ekTkP5KlV5yK9hJ2Afj5ZJMsg4cB4cwyBQCngMYV53ypdQxa2VOamWq3kGT4Yyxu5ielkgnP8rOIAshLwpxoReP14taf+cWbSXREkhNUDZlPms8o1rDlFutQ+Us89/QwOoE9hpjF53S+Yh6JAbEc8ku8LcLyDUfm4Ly55Rm5CPMYCMQbQ/0xtvQnXqkoHekkn6AIZIFp5BuhC58a6U18Tb/Rrt0HWk0tlqbv+pNIK5SV/AJnQLOiGIQImk0fXp6TP6wzAe1hBYoV814Ba6Dkc2GZr3GXfG6QKS5jiDYOKVAPv6VcZ8uXAz1CJfoWQIcI2L0jWqyWHvdqfmkHWmmpkHoObCFI36G7aAzsks9xmCsj6o/EQFUjMqJqabJOjkAzUc5E+QwHjLabCqPaOOW0vUideBH4PYy1Bq9JBPj+6iB0d6koENnFFyoNEcWMCiMYQgPt5mRQyqG0Q/mYqwQzvkCL9agh4k48PN2uRB5iwA7FWnKFARWxtR5UJ8uN2pCA9vDd1uEhhuGYJ+wu7OjKlMFGuAzym/aWo2KhY78a9dthDLTQLcMeUwbuNSPEkKjhO1HfkGHCiuB+KoaKbv672crwqdZeVQfaXgpNOxWlIp2aZFEk6JIblCiVFO6WVROmH6SIpswT3Mrud8UPgeiIseTrhjOnlWrvmjjyg+25AmUYCOS5zVhntlK6l4LFrJuqNBtlb+nUDggftMeFtzmN8nuPMHtllu8K4M/yxKwcTnVNGcCxf0lOiOus/aKIXDufCQJR4MdRapy9zZuYBGyNe5DzzHTyEHFYU0XqrJ6Eew9ttMITDpA3NkDShj62e8UByoh+oFE4IC0aEkuAJXVLNEvmdaRaEW0+c8k8CceHbqEieRqQLP8NV4LBl/krYsFf8JNHnPPR3OI0tXWxNKhVfa8xgkLgETUUnI9SvmXAGddOpZz7aoV4P6SEMVnUnj6pvKYVGtGp8ll4gOyworTOwUrKLtXI85y5e635YqV33e7qArf/UKXowyFKXbIpmMZUDKwbON7LLRvctIKqh0xoYu6XaoEQcjdahUPKQ6sYqG4Khi0NV+I+SXQy3MCiGiWy0vERpVCZOsL0YZ32K9UYjp0Lzqsi4J9c91JdFRfNsT9w+MvNG5TZUDkWW+yiVChGzHw0O+6O6k24kttc08BQAnokPJVgVDVlonFR/I+bx4HJUZ2DJdfJkVSNoB6gOZHlRRAHCDKhWV5bZSg95TDrAciujbWWkhZqgref2OrTLJSE7zqT6shCQgTAonhvsW5y9Z4qDwqL34CrhqUl7uIs97YO/JZtcj8oe9i5k3kZC438Xn2XRu+UFPXzHDzEhYswcPURK5EIpEZORxDfJF33Ev5BL/bbDDjpzNypv0mYi0RwHhL8QrkFflILXdpbQrvOrFn2jAi1pCRj07wh8nXyespxXJjb3m1XRjv8tXUyfi/V3S/W9EUkQKxfIHmoH/1aAp4dbiaGGcbLVUKrLiIoetYMEmv91p7lDYwlb8tsCKJ8SK4S0hN+/iAXY8ZGtHbfpviK0iH35D3sWc/2p3o7Bg04uvXFW5q3ce8NHti7dK4H7yqO5AQHFTSpB3nC9eAmxlPqgv3mFy0YQm1yj4u3JKp8eHrTN7fawt0D9O+Hh4nnuoEtNDBdS/hf+D3E6jvYmjcpAfEmUdMNRwJ+E5cmzFE+2TMfYovy7FPiRN9NBZY2lpLlhZIvb+mpVCHGvgU93oSSx7qhLzy/IuWGdXsEN+Ri4MUkvvHRvFsGyAXWj+mk/dB0rhtT/aZza9kwdCUF15a581+y0NIOXfQL5mGSLkhH2qQ7oq2cGMDGeqBCkShWAxeYaecsitT15SvudBIg7Eab3N1O7KDNlRHhXkIKDKncPc4Tu8Rl/lTUUvjkC5jbxKIm8x7VOz8t1FhfbMvbBa1H7HZtO77CJrcoUSLGf2D/irPHYlL5+CADe1Y+8h592OIvmYbYsjK8AIGWBkZlKwNZaAMMeOVVga2vVDbz/7ovQz6inX0IrFD3mrWEVk1Yb/7/9kRSxMFd8I/qmwwkYY8UyyQQoMW8WK6C5tgwKb3pE0aAEiIPZfSNXVTGZhPKHcQOQBWhYUEu3Ouiz4qxcvW0pa8JvpdoBk94GDVmfaeSIlLKTKCbmMCBzfIitwEZGtQOkCFIVo6SoWPio2wJbISvOu6UWBviWvm+PM9yx5gXKmEchHlkv/szkcFkfHT4j4ciuF9Bi6YrP3ikVwphD5Bc6swjObRwr0YqDgG2KdCgsVFvAhWbiI2Ijko3DOW70xlsFw6U+GE+1TdtlmErd12UddUY/lmzbwSizgbPv8id7pSh81dcFSORO0BtCXSx7ip9GvEFU+IjiJw5aqWLY4HqhNWdrHac5x4SvZFdRlAa7WBL0WlmT/YHvtZ0Z+wYQm5I/W5tXmp72ahN5Xy8vS5sYVbf/LDwmWUUkSflOaI6DNCLSZ4t3DX5SJPFMmcl9xpVmlx2Wbl1Nm7jkTFy9P4Ah9GmCiSgEuIA9Tzsxa+tgDnd30ubEZ7zeDoIq7pQ9yt/Tv4G6MPfYbKjZG/UUcl9vla1KHqXCL7IdB3kkRQLp5Zn+gKuGUBK3ZE40fc0DlLZ0URHoDMSZqwdkeCiyuFLWny/dGb5SYT8/ByYWjplnU26dQWXYiIc7sNvAwAxbfNiLiuk6hjoizC/b+ONMiXk1+DamCI6GYgiOkUxCqPD4M4lPKg7MRqkNtxK3n/CerexCRuoAZv1bn2caJXxyfHHbd7067W/1Ct2eb3mH8XfsFncvShesK18rv4ahzPyir4n7XbG4T8772sT7bNBvooPMCJ3W2XIlrZJIlCIC845JhkxNPVd0Fn1pJe341b+GBC5vTBWFcIokSf3Eg3/5U5jPNAuGhH37fcrGfliRGc7Y4CkCh8BP3smAcVqkZrFyEcrB3sVVqzII3odIdSoNyCfDCoO93huAietxfQVGRatxUnlyPtdgzTnXQw1SCs1xXinN4nIava27czBPJU99vchww6ixtGmSj8Rmkh8LVEBoOW7wL5tx87pcSaHEGURvGQKZbXB8Nd+4WusU5NQg9ZOKaj5ED6JYd7YX+g9sBzUkStY2bywXXrRObQFpINhDJHbbAF6VW+q6iWmaI+n7EmW8KKBm3+LN0JCqvTPUfr+r/3qifqtJU5lmpHBojN0ZKmzo6B49dMhpYNdA6hlfM43kGlRjXvjBWNzYyzDnoWuJOC65HRxuKkvJ131OQA6GokJSMSBB1PITLT3Xzhg4nSD/izeJKETAIUDdtFUGG2WYX5bxgGhpUQmBls1fNN1yohPvcasNpFd7gUAXodUgcFRYj0tkjWJ1DI+Nv7eHFsBl1I7cejN9YzY98wTwtdrPCEQVm4iGJwmvEJkcUewypdjFoml5AQRyIz3YJuyeZ4Gu60EmEmmw5Ucw4FjUJsjUciENSGaCcI8cSMtf6E6TvmPmLAj8K08HL6mEPG6dUDiV0zgdO6GSacVDmZUQJtGyZ5mfC1oGkhU2pRqwj532ARtuD2ppeLScI8/704RyHrnBQDanfnOr1gb/7qUCDxMuWHKtxUQjOke7W/q/JEkk/rmgHdFK7dFaK5mQsL2cQTnSuljqQtTWqmmX52HkC23KBBLXIpVd1XqvsNqYFpyW5naWTUzJiIQeRR3+9vJlN+JwBn8g1qECfMWBC5pdYUkFkfuOIPr3i88Z8lqUSAqjkZjSPNS9Yrfm1l3+RN+Q5+oT/3uXP1nwc5OxFKiNQu6P/uHhV/+Ef/+nd+5/r/94Cv9h0ts+OfDpLCHwVtx/No1OninwoEkG/s5ekqx2tet/d0wYNqnVRCzIwiFB7UZ6eP39OrZ4/18cFXaFP8Foh0Uc+Jcci/u7V8FTyiFoWpSrqfWiqj/oa/+bWbDFXSkg2DjkwrIomFGURhHXG6FnDoyTIi8zpABf5We70xQVaTHiP4AV3PmeuBx3l0DkX2zOU6DjnvBDholxUNDFOuCpdM5r7VMCR+7G9AtzXXNAonvTR69ZVSNF+CBMppUsMpE6GpWEZHQSvrWqaEstjKM4wNjkFLpd87lSfPTCDDrRIhjRQ82DocdnHWz3v0R84sOQ68vEyfguLSnbkNBqq282TJ7eBJ2DIbImgshlz51iph4/iVJztKlFpdqKOiBjnE4k6wZGEv89klCIKy9f4t+TQ30dqkEyEEypRdsQbeVPWVsKyR4aTDcJytseKr96Xro4GNMCU71FgxeW8yHfLiZxa1Y8UHKB5Wx1yuefkfFF7wkWp/W5zlnOUZfForrfQiohKhVF6CKsQC1If9Jk+SSIWNhYqzUHyY4gich3CXPdMh92UBggkRUxdGs1u1pkWqLN5HlCK+7Ts5CdSK6/yxyqf4Ht4pNlQjVXqTDVHoXu0MyX1Uz2hsmeqAaJ7qt3dDtyb3aMwhj/azIereIrT883GKqmsEg5OWkasvS9+b/gb+pzCo0BTibLGztAx08reuHnOWEFQYKJKH39gAz983FDt1qwaFWvBchzezO3O0r7N7SIWmgTeyiGDUvq5AJvR94iLeT3VFJMfhsjPIXETl+HRQ6mgsR6K7w10vJdcnuIzMPm+GfUdgLvm58HoJQaav0Ifyk4Qia+H56FcvczL33CaPjj5TvnpM5WMKXmMmRafceNLOpxp8nvtCMFuFdadsvM3O5CBA3EyhW8Hqclp8qjnGIgKeZN5iEP2svC7d0hm6ELbJSFJ3hMwjj7jTXE2enNPiQAEh4psxDlVeZsel4NNRfrJDg5k5wkKZEcHsCbxDtU9kmCpjvsuy5ZhNMcW5aeqnXSacfZHRO4lbG8Y5XwkRFQgqHN0uxDQV5rHcj97Y5Qhl72v/HmKnVCx+d8vYdL5ny1fAAfzFyVh8gGUfOELIl3U+ZnP2g9kYYuLzy9Xgj4bi6lRRBXYsuOATL+GDzC37XdKxrDBzDVXBiWjIVDlW5TzY/CE9E65xLPAofKdsw98JCmvWbnvqNVnTgeMOMbDHfJGZPb0bKMubf3PA9MaNkLE9I4s7lsdrTNu0U62C88V4HvNV9XWzmEklk87VtW/Mh7PQqx0NLn6+PZAnxt2nirQv37VlW8COhbqunwumr5mJ//3nUH7W5SmWpnVHFJyefl8l48DaFI0YLA11wNsGLDda6cQl1dwuJAJQq/2kc0FpeDtV3Xss4L2oBhdfia5WdHbZ8QouqKVARkhpzpFVi+o6LGl7/FGqIAnx09jYFJhse/peOfgCTkP6JxnZalzQap6UhXZtc3q5DRjmww6OLg+ogY5Usdpz2VWvWucXDNbAS2XVCQBWUjJHbwLRDLcKTPJrVGviIemxGOzeKE6N1Cf80k0NFmAd2IfFuoWGkNnDbJ+l0lwFP9MBwi/xj+HE/xZTpTlnT8H78P61SVQid1oXKbXPZGmTDkJ78Ix1e6Y2ThrkjVAQsj58gZ1lbAZUqSsyk59mk0GkW6g/PlzQMH7Nk4rEoPOl3r2qIKEIwUfyK5VklK9TOMHbBLrgxKy9GrdQobS9sluPQqJL6h+V3CuraDi7uHBIJGA/RSAVTs09gH7oyZN0j6wZ+loOm8SfUaTHgQ4eZhnB1ogaRdedJVhTcS88Zzyq+Vd77rnCO2YhwYfX32ZtaNPUNIlWufXV0tQJ0+albzSOCLwYubtZZleajqgLVVZ2r9yO3l2s7CltiXGcER1AOnzKp3Phk/+P3DyqDC1sgAA", gz: 1 }, "/solo": { type: "text/html; charset=utf-8", b64: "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", gz: 1 }, "/manifest.webmanifest": { type: "application/manifest+json", b64: "H4sIAAAAAAAC/5WPMU/DMBCF9/6KkxlYQqIiVUBXRhZ2hCrHviRWHZ9lO6ihyn/nnNCqCHXo4Fj3vZd3z8cVgDBabEGUlSjy5GSPeX6VQYMzbZfAE9lFjB2FtPtjeT+LGqMKxidDLqtviB5SkGoP1EDqcM4B6TTgF4aRHN5H6PkagRyo877yd1eSvGsI9rJdVOTxEmgTvZVjRvyD09Jy4CJRMOiSPPXxXD1Ikxax5l5toMHpnSJLITvumuem3jwtBi7c4xXNKHKR6QcPAEcRg8qeGVf5+7B+eSy9a0XBtcw3ZrNgduCTWRqXV5hetlhl41Rczdqs/2cxO/C5OauXcS9ri7eHMvRD8BRnfsoRE6/6XE2rH4XcP/hKAgAA", gz: 1 }, "/icons/icon-maskable-512.png": { type: "image/png", b64: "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", keep: 1 }, "/icons/icon-192.png": { type: "image/png", b64: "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", keep: 1 }, "/icons/apple-touch-icon.png": { type: "image/png", b64: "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", keep: 1 }, "/icons/icon-512.png": { type: "image/png", b64: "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", keep: 1 }, "/fonts/anton-latin-ext-400-normal.woff2": { type: "font/woff2", b64: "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", keep: 1 }, "/fonts/anton-latin-400-normal.woff2": { type: "font/woff2", b64: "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", keep: 1 }, "/fonts/figtree-latin-ext-wght-normal.woff2": { type: "font/woff2", b64: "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", keep: 1 }, "/fonts/figtree-latin-wght-normal.woff2": { type: "font/woff2", b64: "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", keep: 1 }, "/fonts/LICENSE-figtree.txt": { type: "text/plain; charset=utf-8", b64: "H4sIAAAAAAAC/6VXXXPbuhF9x6/Y8UMnnqHtG7e3nckbI1Ex58qULkUnzSNFQhJqkmABUor+fc8C1KedO7dtxjOhQGD37Nnds+BIt3uj1puOHn95fKRsI2mi1p2RkuZG/0sWHYV9t9HG0odN17X208PDWnWbfnlf6PpBGvVavsqmkeX+YeUP3gqRbZSliW46WuhVt8uNJCxUqpCNlSX1TSkNdfC1iKc0a2XjN0/9hoC+SmOVbujj/cd7b2w4y2YK3SoYWcpK7wLKm5IX88pqyre5qvJlJWkHiJTTJPyd8u6TYOQAbguj2s7eW1Xda7N+mE2mQoi7//2fcPjnUUKTWZLRNB5FySI6h0939Ph3msil6XOzB8m//OP/cijmaRQ+f55GglO11oib9Mpx+YZH+oAAb4nZ7zTZTtV9lXcgR5uq3KlSilJuwWJbSxyClUJXoE+bvFNbSSs21foisIEz0betNp3z5t4WRmKvboRcrfDCQcmLvJS1KlxmKtWsewXXBYzXdd+oTknrswaDsL4FDmRqxRWHVaE5ipXJawmYr6Qa2m1UsXH+LNX5Hoknu0FQpc99zUbwAzvb3HQNuN+oVrgK0EBq7L1wZIEMlAmKxroAjtXoLQMNDPdYCEBVXyp+qHWpVsp7EvCISIxa9h2fAuBqTzlKUzdr/h9G947sRndkdYUS3fNibWW1lfaem0s4ZwHAFhV88MFmT+gGtfWkc9B4X+QNw1miUyoGIuulLEt+uoIBYA/aeHe+6GHPHppu4Bdcb/LOvTLSSgO6RAOG7REux81wr5E40ANDzPbpvQ3ERu9QP8ahZSMAbGQl81OLs0eXA+r2reTqGFj3ZBj5714Z6coP9XPKBNZy5POgE2f9X2qgZmd521Z7gb2OQF30zoorSHZvmdvuiF07uVHmPACUxTiaxEmcxbNkIW4u9OoGGFaoHUbDZqx0HbJSFfwfo/QJptFBRMUT8iDNB3v7HnYmsMBJg7qpc/PK6bNoqmLDdChX3cJXBhzq3hTSOwxQCAoJHvTLZ2II2fUfQrlJh8x6CUiQ3vMYmCWfctvKYihq75zyVeflWBTHaWBh2CUGsbD1GZZVk1cHbbvmh6UDOsGqB5oupR+d3+pGuhqy4rx6r/mjI3/s8/nQfe/4vGqbGprD1vLSNVWnA7ytZIcfgeD+6JcQoa7nBbq7O4gF14VTGI2ZgWVXr6shoCNovyKuKQjYYbHJmzUbRf3Wua80LLNMHirwkgzGLhq5I9lsldENc8zB+in7NkSr1g33mGQ3kp/Q1GvoY83PnSw2jSrySuyM4izCvW+4Fla0Cw2hNEfGh3RdYIL7eZQ+x4sFGoH+QqNZMh6aYi5NrawbZqhP2JUIDt6bjrXIiTbPDcjxWgYH0INrvezQxGBB5Dyzj8xe+HaHep75LLr7wO2E8Epn0MneIMP74EL6/AyBtFYXKo2+O/50FwV77lac3KIi3O1mIGSleTJwysBWqbiQ7SchPt5SIpVXsDepbLQ5VIxC5hXOQW17VMipeAI0NB0rBweuixrNfRhqw8iALVmtkJTH2z8++S6hB2uH0fHfzIvgamDIHOrACRFcQkimn5y4ImwlnbQCcgyF8zP9TO+cxkP2/Cw7CFtJA5+sPh3O3OUYoOgL+aM7qN2mr/PmDlJeusvcBg/cE9owmQ5BC6CtUXybqQESnXHaXssOTx3uFEpWpXVh8jl2ABNL8ImbmFfyi/GtrTycGeYvVF5BrLdK7k5qhWo1yM5fURr6TVJ+nhMcc28udFqwTvtxATiW5I8W7KmOuJ073ITaiwYcOu+ApNAG87zlgkWXXavoMFSwA9kfpLnhKwsmJ/fFUPmgsXaEMGIeESzSLd8TmjPB4KB5Yv7t1t0ImgH2EO07Aj6M3OHr4WzvRR/yTQ4dPNwe3C3EXwtrzS0umxJfHpJt5SWuGp1yY3QvrmnH1h+FbF0758Vro3eo/bUcWBrkD/tOOMR7mH0JX4A2vk387eE6PeKUHnDzq+fmSt+OcgRTJ3EK3htBgah765g4b1nkAZckJO7tlcKLoDvkKbyYrtd3sPO+pJ/dvcSfvXvRT+5e4nT3up4yGU+ZJOTRcvlVt5RQTDbeoxg4pK1WuNGvzgfyQXUO6sx3V8Fo0O98lYsXo2kYP0epyJ4i/z22mE2yb2EaUbygeTr7Go+jMd2EC/y+CehbnD3NXjLCjjRMsu/4QKAw+U6/xck4ENE/8aW1WNAspfh5Po2jcUBxMpq+jOPkC33GuWTGX3zPcQaj2cwdHUzFEc5NBLCMnvAz/BxP4+x7QJM4S9jmBEZDmodpFo9epmFK85d0PsOHY5iMYTaJk0kKL9FzlGQCqEaz+fc0/vKUBTiUYTGgLA3H0XOY/hYwwhlCTsltuQdK2KDoa8QMPIXTKeGtONqgp9l0jN2fI6AP8SXp4QC94y+gcfgcfokWJ7u8zUcgTgzwgS9REqXhNKDFPBrF/ADq4jQaZY4r0I3gpw4h7hSL6PcXLGCfGFwgB0+RcwHMIf5GXBrkIk4QIdvJZml2hPItXkQBhWm8AAQxSWeAyynECU76CyjkfCUDXk4Lr70tCOzi08IHOI7CKQwuGMabvffiP5J0HA4kEQAA", gz: 1 }, "/fonts/LICENSE-anton.txt": { type: "text/plain; charset=utf-8", b64: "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", gz: 1 }, "/fonts/fonts.css": { type: "text/css; charset=utf-8", b64: "H4sIAAAAAAAC/8VUy27bMBC85yuEXpKgZcElKYpyLiEp6Q/6AUIipwYcObAVuEHRf+9SQ+dRJGgbA+2FO0PtktQ+5nK5GSex7K+G4vtJUWR2u1o/LIpTP06b8fTisL+bHtbDohg329t+/bh7vdrdrXt23+37u8fd/bC6+TotCiNl2tttrxbF/XZ91qcjxbqfVqMYvk2Cvwsc+Hm/WS7VOYczm84+zPTDeYq+H1dXm+tBbPvxhh/w5aP8xEuTFjVDP6/EZ5EG1EpQSTMsjSAH6CxDD9gKqs0Ma971cPDs60vAGiYKCoCRj+/wsXNCUZgfQK1QeIVSiqEGtEJpQF3BeN5pZ2hIKNPNEG9UpRaqNIAcWSKkrGFwkcUlFqfaUihrAfkxNgLi1ErBlDCNUBVudgh2HOEQUcO1NkLVcK8dDPIbcGvAi0ItVPCAiA/8+xE+sWKI3QbuDc5o58s1l0dLAtQMDaBjOP+oRu60QrqbqoEN8/9Tm8rb4pFsq2xb2I4L3nZImMz1kKgqW06v9CYTm0iVSY7wIdvcVYFLJIPKpMy2Tps+k5gI3ImQ12glpyCXJdomp4XbIlazh6+4MXipQIxkYgjE1UxcA+IdE+8zaRJpQYJiEuqLkx8nl/9xeI8fXIGe9FJ0HWY2z2saXeQzBHHos4ikNsh+E9/RUUrKg83VptQXlPuCXCK5upSqS21up9wHCm+QLC686ExSU+gcZg49hkdTjqSass3qQCrb8rd17FY303YYjqskZ6qof6nmEgc/E+M9+76jqK8LMUaCiMUV7U7KM8Qsq/aFUkMiiVNJkEhiiSTjADnMQApK+ULVLaBNELJg2RdtRbERFFFAelLrLMbxuT692UZQFpdkx5WvyY1+KTd/MJX/qJrHVfJpMtHHvn17RP9qLo+buuMH7SdfBEZL7ggAAA==", gz: 1 } };

// src/server.js
var LETTERS = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";
var CODE = /^[A-HJKMNP-Z2-9]{5}$/;
var DAY = 24 * 60 * 60 * 1e3;
var MAX_SOCKETS = 20;
var MAX_TABLES = 2e3;
var rooms = /* @__PURE__ */ new Map();
var SECRET = process.env.SECRET || process.env.RENDER_SERVICE_ID || "local";
var sign = (s) => (0, import_node_crypto.createHmac)("sha256", SECRET).update(s).digest();
var hash = (token) => (0, import_node_crypto.createHash)("sha256").update(token).digest("hex");
var send = (ws, data) => {
  if (ws.readyState === 1) ws.send(JSON.stringify(data));
};
function seal(rev, table) {
  const body = (0, import_node_zlib.deflateRawSync)(JSON.stringify({ rev, at: Date.now(), table: { ...table, undo: [] } })).toString("base64url");
  return body + "." + sign(body).toString("base64url");
}
function unseal(text) {
  try {
    const [body, mac] = String(text).split("."), got = Buffer.from(mac, "base64url"), want = sign(body);
    if (got.length !== want.length || !(0, import_node_crypto.timingSafeEqual)(got, want)) return null;
    const saved = JSON.parse((0, import_node_zlib.inflateRawSync)(Buffer.from(body, "base64url"), { maxOutputLength: 1e6 }));
    return Date.now() - saved.at < DAY ? saved : null;
  } catch {
    return null;
  }
}
var Room = class {
  sockets = /* @__PURE__ */ new Map();
  // socket -> hashed token, or null before hello
  touched = Date.now();
  played = false;
  // true once someone acts after a restore
  constructor(table, rev = 1) {
    this.set(table, rev);
  }
  set(table, rev) {
    this.table = table;
    this.rev = rev;
    this.seal = seal(rev, table);
    this.touched = Date.now();
  }
  online() {
    return new Set([...this.sockets.values()].map((t) => t && member(this.table, t)?.id).filter(Boolean));
  }
  broadcast() {
    const online = this.online();
    for (const [ws, token] of this.sockets) if (token)
      send(ws, member(this.table, token) ? { type: "table", table: view(this.table, token, online), rev: this.rev, seal: this.seal } : { type: "guest", open: this.table.open });
  }
};
var newCode = () => Array.from({ length: 5 }, () => LETTERS[(0, import_node_crypto.randomInt)(LETTERS.length)]).join("");
function create() {
  if (rooms.size >= MAX_TABLES) return null;
  let code;
  do
    code = newCode();
  while (rooms.has(code));
  rooms.set(code, new Room(newTable(code)));
  return code;
}
function receive(ws, code, raw) {
  if (raw === "ping") return ws.send("pong");
  let m;
  try {
    m = JSON.parse(raw);
  } catch {
    return;
  }
  if (!m || typeof m !== "object") return;
  let room = rooms.get(code);
  if (m.a === "hello") {
    if (ws.token || !/^[0-9a-f]{32}$/.test(m.token)) return;
    ws.token = hash(m.token);
    if (!room) return send(ws, { type: "missing" });
    if (room.sockets.size >= MAX_SOCKETS) return ws.close(4008, "Too many connections");
    room.sockets.set(ws, ws.token);
    return room.broadcast();
  }
  if (!ws.token) return;
  if (m.a === "restore") {
    const saved = unseal(m.seal), ok = saved && saved.table.code === code && member(saved.table, ws.token);
    if (!room) {
      if (!ok || rooms.size >= MAX_TABLES) return send(ws, { type: "gone" });
      rooms.set(code, room = new Room(saved.table, saved.rev));
      room.restored = true;
    } else if (ok && room.restored && !room.played && saved.rev > room.rev) room.set(saved.table, saved.rev);
    room.sockets.set(ws, ws.token);
    return room.broadcast();
  }
  if (!room) return send(ws, { type: "missing" });
  if (!room.sockets.has(ws)) return;
  try {
    room.set(act(room.table, ws.token, m, room.online()), room.rev + 1);
    room.played = true;
    room.broadcast();
  } catch (e) {
    if (!(e instanceof Refused)) console.error(e);
    send(ws, { type: "no", msg: e instanceof Refused ? e.message : "Something went wrong. Try again." });
  }
}
var server = import_node_http.default.createServer((req, res) => {
  const path = new URL(req.url, "http://x").pathname;
  if (path === "/api/new" && req.method === "POST") {
    const code = create();
    res.writeHead(code ? 200 : 503, { "content-type": "application/json", "cache-control": "no-store" });
    return res.end(JSON.stringify({ code }));
  }
  const f = Object.hasOwn(files_default, path) && (req.method === "GET" || req.method === "HEAD") ? files_default[path] : null;
  if (!f) {
    res.writeHead(404, { "content-type": "text/plain" });
    return res.end("Not found");
  }
  f.data ??= Buffer.from(f.b64, "base64");
  res.writeHead(200, {
    "content-type": f.type,
    "content-length": f.data.length,
    "x-content-type-options": "nosniff",
    "cache-control": f.keep ? "public, max-age=604800" : "no-cache",
    ...f.gz && { "content-encoding": "gzip" }
  });
  res.end(req.method === "HEAD" ? void 0 : f.data);
});
var wss = new import_websocket_server.default({ noServer: true, maxPayload: 64 * 1024 });
server.on("upgrade", (req, socket, head) => {
  const code = req.url.match(/^\/api\/table\/(\w+)$/)?.[1];
  if (!code || !CODE.test(code)) return socket.destroy();
  wss.handleUpgrade(req, socket, head, (ws) => {
    ws.alive = true;
    ws.on("pong", () => {
      ws.alive = true;
    });
    ws.on("message", (data, binary) => {
      ws.alive = true;
      if (!binary) receive(ws, code, data.toString());
    });
    ws.on("close", () => {
      const r = rooms.get(code);
      if (r?.sockets.delete(ws)) r.broadcast();
    });
    ws.on("error", () => {
    });
  });
});
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) ws.terminate();
    else {
      ws.alive = false;
      ws.ping();
    }
  }
  for (const [code, r] of rooms) if (!r.sockets.size && Date.now() - r.touched > (r.table.players.length ? DAY : 6e5)) rooms.delete(code);
}, 3e4);
process.on("SIGTERM", () => {
  for (const ws of wss.clients) ws.close(1012, "Server restarting");
  server.close();
  setTimeout(() => process.exit(0), 500);
});
var port = process.env.PORT || 3e3;
server.listen(port, "0.0.0.0", () => console.log("Card night pool is running on port " + port));
