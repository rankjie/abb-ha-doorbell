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
    // Video first: ffmpeg times each input from when it opens it.
    assert.equal(inputs[0][0], 'mpegts');
    assert.match(inputs[0][1], /^tcp:\/\/127\.0\.0\.1:\d+$/);
    assert.equal(inputs[1][0], '8000');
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

test('the ring-only feed rejects an HA poll missing door_call_active', async t => {
    const { doorbell, camera } = await doorbellWithCamera({ ring_only: true, door_call_active: true });
    const open = t.mock.method(AbbDoorbellProvider.RingOnlyFeed.prototype, 'open', async () => []);
    await doorbell.getVideoStream(homeKitRequest());
    const { callActive } = open.mock.calls[0].this.options;

    delete camera.attributes.door_call_active;
    await assert.rejects(callActive(), /door_call_active/);
    camera.attributes.door_call_active = false;
    assert.equal(await callActive(), false);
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

test("the ring-only feed gives ffmpeg its video first, then audio that starts as it connects", async () => {
    const net = require('node:net');
    const feed = new AbbDoorbellProvider.RingOnlyFeed({
        ffmpegPath: process.execPath,
        placeholderPath: 'unused.jpg',
        callActive: async () => false,
        liveInputArguments: async () => [],
        console: { log() {}, warn() {} },
    });
    const inputs = Array.from(await feed.open());
    assert.ok(!inputs.includes('nobuffer'), 'the probe keeps the key frame it read');
    // ffmpeg opens inputs in order and times each from its own start: audio
    // opened first ran seconds behind the picture on ffmpeg 6.
    const formats = inputs.filter((_arg, i) => inputs[i - 1] === '-f');
    assert.deepEqual(formats, ['mpegts', 'alaw']);
    const audioArgs = inputs.slice(inputs.indexOf('-i') + 2);
    assert.equal(audioArgs[audioArgs.indexOf('-probesize') + 1], '32', 'no two-second audio probe');
    const audioPort = Number(inputs.filter(arg => String(arg).startsWith('tcp://'))[1].split(':')[2]);
    let received = 0;
    const socket = net.connect(audioPort, '127.0.0.1').on('error', () => {});
    socket.on('data', chunk => received += chunk.length);
    await new Promise(resolve => setTimeout(resolve, 300));
    assert.ok(received >= 800 && received <= 3200, `paced from the moment it connects (${received} bytes in 300 ms)`);
    socket.destroy();
    feed.close('test over');
});

test('a stalled live producer is cancelled when the call ends before it outputs video', async () => {
    const fs = require('node:fs');
    const os = require('node:os');
    const path = require('node:path');
    const net = require('node:net');

    const fakeFfmpeg = path.join(os.tmpdir(), `fake-ffmpeg-${process.pid}-${Date.now()}.sh`);
    fs.writeFileSync(
        fakeFfmpeg,
        `#!/bin/sh\n`
        + `for arg in "$@"; do\n`
        + `  if [ "$arg" = "-loop" ]; then\n`
        + `    printf '%188s' ''\n`
        + `    break\n`
        + `  fi\n`
        + `done\n`
        + `exec sleep 10\n`,
        { mode: 0o755 },
    );

    let active = true;
    let liveAttempts = 0;
    let received = 0;
    const feed = new AbbDoorbellProvider.RingOnlyFeed({
        ffmpegPath: fakeFfmpeg,
        placeholderPath: 'unused.jpg',
        callActive: async () => active,
        liveInputArguments: async () => {
            liveAttempts++;
            return ['-i', 'rtsp://127.0.0.1/stalled'];
        },
        console: { log() {}, warn() {} },
        pollMs: 25,
    });
    try {
        const inputs = Array.from(await feed.open());
        const videoPort = Number(inputs.filter(arg => String(arg).startsWith('tcp://'))[0].split(':')[2]);
        const socket = net.connect(videoPort, '127.0.0.1').on('error', () => {});
        socket.on('data', chunk => received += chunk.length);
        const waitUntil = async (fn, timeoutMs = 1500) => {
            const end = Date.now() + timeoutMs;
            while (!fn() && Date.now() < end)
                await new Promise(resolve => setTimeout(resolve, 20));
        };
        await waitUntil(() => liveAttempts === 1);
        assert.equal(liveAttempts, 1, 'live producer was started');
        await new Promise(resolve => setTimeout(resolve, 80));
        assert.equal(received, 0, 'stalled live producer has not sent video');
        active = false;
        await waitUntil(() => received >= 188);
        assert.ok(received >= 188, `cancelled stalled live producer and fell back to placeholder (${received} bytes)`);
        socket.destroy();
    }
    finally {
        feed.close('test over');
        fs.rmSync(fakeFfmpeg, { force: true });
    }
});

/**
 * A feed whose sources are stand-ins, so a test drives what it shows by
 * hand: no ffmpeg runs.
 */
function feedWithFakeSources() {
    const state = { active: false, started: [], warnings: [] };
    const feed = new AbbDoorbellProvider.RingOnlyFeed({
        ffmpegPath: 'unused',
        placeholderPath: 'waiting.jpg',
        callActive: async () => state.active,
        liveInputArguments: async () => [],
        console: { log() {}, warn: message => state.warnings.push(String(message)) },
    });
    const source = kind => ({
        source: kind,
        process: { kill() {} },
        remainder: Buffer.alloc(0),
        stopped: false,
        startedAt: Date.now(),
    });
    feed.switchTo = async kind => {
        state.started.push(kind);
        feed.next = source(kind);
    };
    // The picture is up, as it is once a viewer has connected.
    feed.current = source('placeholder');
    return { feed, state };
}

test('a door source that shows no picture is let go, and left alone until its call ends', async () => {
    const { feed, state } = feedWithFakeSources();
    state.active = true;
    await feed.tick();
    assert.deepEqual(state.started, ['live']);
    const door = feed.next;

    feed.liveShowedNothing(door);
    assert.equal(door.stopped, true, 'its source no longer holds the call');
    assert.equal(feed.next, undefined);
    assert.equal(state.warnings.length, 1);

    // The call is still up: do not attach to it again.
    feed.lastLiveAttempt = 0;
    await feed.tick();
    assert.deepEqual(state.started, ['live']);

    // It ended and another one started: that one gets its chance.
    state.active = false;
    await feed.tick();
    state.active = true;
    feed.lastLiveAttempt = 0;
    await feed.tick();
    assert.deepEqual(state.started, ['live', 'live']);
});

test('a failed HA poll cannot restart a stalled source on the same call', async t => {
    const { feed, state } = feedWithFakeSources();
    state.active = true;
    await feed.tick();
    feed.liveShowedNothing(feed.next);
    feed.lastLiveAttempt = 0;

    t.mock.method(feed.options, 'callActive', async () => {
        throw new Error('HA unavailable');
    }, { times: 1 });
    await feed.tick();
    await feed.tick();
    assert.deepEqual(state.started, ['live']);
});

test('a door source that did show its picture is not given up on', async () => {
    const { feed, state } = feedWithFakeSources();
    state.active = true;
    await feed.tick();
    const door = feed.next;
    feed.onVideo(door, Buffer.alloc(188));
    assert.equal(feed.current, door);
    feed.liveShowedNothing(door);
    assert.equal(door.stopped, false);
    assert.deepEqual(state.warnings, []);
});

test("the door's source gets a time limit for its first picture when it starts", async () => {
    const feed = new AbbDoorbellProvider.RingOnlyFeed({
        // Not ffmpeg: it exits at once, which is all this test needs.
        ffmpegPath: process.execPath,
        placeholderPath: 'unused.jpg',
        callActive: async () => true,
        liveInputArguments: async () => [],
        console: { log() {}, warn() {} },
        liveFirstPictureMs: 60000,
    });
    await feed.switchTo('live', []);
    const door = feed.next;
    assert.ok(door.firstPicture, 'the limit is running');
    feed.close('test over');
    assert.equal(door.stopped, true);
});
