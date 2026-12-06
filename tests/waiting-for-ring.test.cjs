const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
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

function loopedPicture(media) {
    const args = media.ffmpegInput.inputArguments;
    assert.equal(media.ffmpegInput.url, undefined);
    assert.equal(args[args.indexOf('-loop') + 1], '1');
    return readFileSync(args[args.indexOf('-i') + 1]);
}

test('a ring-only station without a call streams the waiting-for-ring picture', async () => {
    const { doorbell } = await doorbellWithCamera({ ring_only: true, door_call_active: false });
    const media = await doorbell.getVideoStream(homeKitRequest());

    const picture = loopedPicture(media);
    assert.deepEqual(picture.subarray(0, 3), JPEG_START);
    assert.ok(picture.length > 1000, 'the placeholder is a real picture');
    assert.ok(media.ffmpegInput.inputArguments.includes('anullsrc=r=8000:cl=mono'));
    assert.equal(media.ffmpegInput.mediaStreamOptions.id, 'waiting-for-ring');
});

test('a ring-only station during its call streams the station', async () => {
    const { doorbell } = await doorbellWithCamera({ ring_only: true, door_call_active: true });
    const media = await doorbell.getVideoStream(homeKitRequest());
    assert.equal(media.ffmpegInput.url, RTSP_URL);
});

test('a station without ring_only streams the station as before', async () => {
    const { doorbell } = await doorbellWithCamera();
    const media = await doorbell.getVideoStream(homeKitRequest());
    assert.equal(media.ffmpegInput.url, RTSP_URL);
});

test('a ring-only station without a call shows the waiting picture as its snapshot', async () => {
    const { doorbell } = await doorbellWithCamera({ ring_only: true, door_call_active: false });
    const picture = await doorbell.takePicture();
    const streamed = loopedPicture(await doorbell.getVideoStream(homeKitRequest()));
    assert.deepEqual(picture.data, streamed);
});

test('a snapshot during the call keeps the plain fallback', async () => {
    const { doorbell } = await doorbellWithCamera({ ring_only: true, door_call_active: true });
    const picture = await doorbell.takePicture();
    assert.ok(picture.data.length < 1000, 'the 1x1 fallback, not the waiting picture');
});
