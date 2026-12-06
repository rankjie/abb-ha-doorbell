const assert = require('node:assert/strict');
const { test } = require('node:test');
const AbbDoorbellProvider = require('./plugin.cjs');

const CAMERA = 'camera.abb_welcome_front';
const RTSP_URL = 'rtsp://192.168.1.10:18556/abb_01';
const JPEG_START = Buffer.from([0xff, 0xd8, 0xff]);

function homeKitRequest() {
    return {
        destinationType: '@scrypted/homekit',
        destinationId: '192.168.1.20',
        destination: 'local',
        // Skip arming so the test only exercises the stream choice.
        refresh: true,
    };
}

async function doorbellWithCamera(cameraAttributes = {}) {
    // Skip provider startup so the test only exercises the stream request.
    const provider = Object.create(AbbDoorbellProvider.prototype);
    const settings = new Map([['cameraEntityId', CAMERA]]);
    provider.storage = {
        getItem: key => settings.get(key),
        setItem: (key, value) => settings.set(key, value),
    };
    provider.doorbells = new Map();
    provider.deviceNames = new Map();
    const camera = {
        entity_id: CAMERA,
        state: 'idle',
        attributes: {
            friendly_name: 'ABB Welcome 01 Camera',
            go2rtc_stream: 'abb_01',
            lan_rtsp_url: RTSP_URL,
            ...cameraAttributes,
        },
    };
    provider.callHa = async path => path === '/api/states' ? [camera] : camera;
    // No camera picture, so a snapshot falls back to a built-in one.
    provider.fetchHa = async () => new Response('', { status: 500 });
    const doorbell = await provider.getDevice('front-door');
    return { doorbell, camera };
}

function feedInputs(media) {
    const args = media.ffmpegInput.inputArguments;
    assert.equal(media.ffmpegInput.url, undefined);
    assert.equal(media.ffmpegInput.mediaStreamOptions.id, 'ring-only-feed');
    const inputs = args.flatMap((arg, i) => arg === '-i' ? [[args[i - 1], args[i + 1]]] : []);
    assert.equal(inputs.length, 2);
    assert.equal(inputs[0][0], '8000');
    assert.match(inputs[0][1], /^tcp:\/\/127\.0\.0\.1:\d+$/);
    assert.equal(inputs[1][0], 'mpegts');
    assert.equal(args[args.indexOf('alaw') - 1], '-f');
    assert.match(inputs[1][1], /^tcp:\/\/127\.0\.0\.1:\d+$/);
}

test('a ring-only station without a call streams the switching feed', async () => {
    const { doorbell } = await doorbellWithCamera({ ring_only: true, door_call_active: false });
    feedInputs(await doorbell.getVideoStream(homeKitRequest()));
});

test('a ring-only station during its call streams the switching feed too', async () => {
    const { doorbell } = await doorbellWithCamera({ ring_only: true, door_call_active: true });
    feedInputs(await doorbell.getVideoStream(homeKitRequest()));
});

test('a station without ring_only streams the station as before', async () => {
    const { doorbell } = await doorbellWithCamera();
    const media = await doorbell.getVideoStream(homeKitRequest());
    assert.equal(media.ffmpegInput.url, RTSP_URL);
});

test('a ring-only station without a call shows the waiting picture as its snapshot', async () => {
    const { doorbell } = await doorbellWithCamera({ ring_only: true, door_call_active: false });
    const picture = await doorbell.takePicture();
    assert.deepEqual(picture.data.subarray(0, 3), JPEG_START);
    assert.ok(picture.data.length > 1000, 'the placeholder is a real picture');
});

test('a snapshot during the call keeps the plain fallback', async () => {
    const { doorbell } = await doorbellWithCamera({ ring_only: true, door_call_active: true });
    const picture = await doorbell.takePicture();
    assert.ok(picture.data.length < 1000, 'the 1x1 fallback, not the waiting picture');
});
