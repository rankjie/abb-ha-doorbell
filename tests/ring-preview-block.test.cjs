const assert = require('node:assert/strict');
const { test } = require('node:test');
const AbbDoorbellProvider = require('./plugin.cjs');

const HUB_IP = '192.168.1.50';
const CAMERA = 'camera.abb_welcome_front';
const RTSP_URL = 'rtsp://192.168.1.10:18556/abb_01';

function hubPreviewRequest(overrides = {}) {
    return {
        destinationType: '@scrypted/homekit',
        destinationId: HUB_IP,
        destination: 'local',
        // Skip arming so the test only exercises the preview block.
        refresh: true,
        ...overrides,
    };
}

async function ringingDoorbell(cameraAttributes = {}) {
    // Skip provider startup so the test only exercises the stream request.
    const provider = Object.create(AbbDoorbellProvider.prototype);
    const settings = new Map([
        ['cameraEntityId', CAMERA],
        ['appleHomeHubPresent', 'true'],
        ['blockAppleHomeHubPreview', 'true'],
        ['blockedHomeKitClientIds', HUB_IP],
    ]);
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

    const doorbell = await provider.getDevice('front-door');
    doorbell.updateRingState = () => {};
    doorbell.triggerRing(1);
    return { doorbell, camera };
}

test('a hub preview during a ring is rejected', async () => {
    const { doorbell } = await ringingDoorbell();
    await assert.rejects(
        doorbell.getVideoStream(hubPreviewRequest()),
        /preview blocked for 192\.168\.1\.50/,
    );
});

test('a hub preview is rejected when HA reports the preview option off', async () => {
    const { doorbell } = await ringingDoorbell({ preview_before_answer: false });
    await assert.rejects(doorbell.getVideoStream(hubPreviewRequest()), /preview blocked/);
});

test('a hub preview is allowed when HA only previews a ringing call', async () => {
    const { doorbell } = await ringingDoorbell({ preview_before_answer: true });
    const media = await doorbell.getVideoStream(hubPreviewRequest());
    assert.equal(media.ffmpegInput.url, RTSP_URL);
});

test('the preview option is read live for each request', async () => {
    const { doorbell, camera } = await ringingDoorbell({ preview_before_answer: true });
    await doorbell.getVideoStream(hubPreviewRequest());

    camera.attributes.preview_before_answer = false;
    await assert.rejects(doorbell.getVideoStream(hubPreviewRequest()), /preview blocked/);
});

test('other HomeKit clients are not asked about during a ring', async () => {
    const { doorbell } = await ringingDoorbell();
    const media = await doorbell.getVideoStream(
        hubPreviewRequest({ destinationId: '192.168.1.77' }),
    );
    assert.equal(media.ffmpegInput.url, RTSP_URL);
});
