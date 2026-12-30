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
const sdkMock = {
    ScryptedDeviceBase: class {
        constructor(nativeId) {
            this.id = nativeId;
            this.nativeId = nativeId;
            this.console = { log() {}, warn() {}, error() {} };
        }
    },
    ScryptedDeviceType: {
        Doorbell: 'Doorbell',
        Switch: 'Switch',
        Lock: 'Lock',
    },
    ScryptedInterface: {
        VideoCamera: 'VideoCamera',
        Camera: 'Camera',
        Intercom: 'Intercom',
        BinarySensor: 'BinarySensor',
        DeviceProvider: 'DeviceProvider',
        Settings: 'Settings',
        OnOff: 'OnOff',
        Lock: 'Lock',
    },
    LockState: {
        Locked: 'Locked',
        Unlocked: 'Unlocked',
        Jammed: 'Jammed',
    },
    ScryptedMimeTypes: {
        FFmpegInput: 'x-scrypted/x-ffmpeg-input',
    },
    deviceManager: {
        async onDevicesChanged() {},
        getDeviceState() {
            return {};
        },
    },
    systemManager: {
        getDeviceById() {
            return undefined;
        },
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
        return sdkMock;
    },
}, { filename });

module.exports = pluginExports.default;
module.exports.RingOnlyFeed = pluginExports.RingOnlyFeed;
module.exports.sdk = sdkMock;
