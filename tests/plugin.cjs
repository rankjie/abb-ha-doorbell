const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { runInNewContext } = require('node:vm');
const ts = require('typescript');

const filename = join(__dirname, '../src/main.ts');
const { outputText } = ts.transpileModule(readFileSync(filename, 'utf8'), {
    compilerOptions: {
        module: ts.ModuleKind.CommonJS,
        target: ts.ScriptTarget.ES2022,
        esModuleInterop: true,
    },
    fileName: filename,
});
const pluginExports = {};
runInNewContext(outputText, {
    exports: pluginExports,
    Buffer,
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
    require(id) {
        if (id !== '@scrypted/sdk')
            return require(id);
        return {
            ScryptedDeviceBase: class {
                constructor(nativeId) {
                    this.id = nativeId;
                    this.console = { log() {}, warn() {} };
                }
            },
            mediaManager: {
                async getFFmpegPath() {
                    return 'ffmpeg';
                },
                async createMediaObject(data, mimeType, options) {
                    return { data, mimeType, ...options };
                },
                async createFFmpegMediaObject(ffmpegInput, options) {
                    return { ffmpegInput, ...options };
                },
            },
        };
    },
}, { filename });

module.exports = pluginExports.default;
module.exports.RingOnlyFeed = pluginExports.RingOnlyFeed;
