const assert = require('node:assert/strict');
const { test } = require('node:test');
const AbbDoorbellProvider = require('./plugin.cjs');

const CAMERA = 'camera.abb_welcome_front';
// 100 ms of 8 kHz 16-bit mono speech.
const CHUNK_BYTES = 1600;

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

async function talkingDoorbell({ unansweredStarts = 0, startDelayMs = 0, pcmDelayMs = () => 0 } = {}) {
    // Skip provider startup so the test only exercises talkback.
    const provider = Object.create(AbbDoorbellProvider.prototype);
    const settings = new Map([
        ['cameraEntityId', CAMERA],
        ['talkChunkMs', '100'],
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
        attributes: { friendly_name: 'ABB Welcome 01 Camera' },
    };
    provider.callHa = async path => path === '/api/states' ? [camera] : camera;

    const sent = [];
    const services = [];
    let starts = 0;
    let pcmCalls = 0;
    provider.callHaService = async (_domain, service, data) => {
        services.push(service);
        if (service === 'talk_start') {
            if (startDelayMs)
                await sleep(startDelayMs);
            if (++starts <= unansweredStarts)
                throw new Error('the door call is not there yet');
        }
        if (service === 'talk_pcm16le') {
            await sleep(pcmDelayMs(pcmCalls++));
            sent.push(Buffer.from(data.pcm16le, 'base64'));
        }
    };

    const doorbell = await provider.getDevice('front-door');
    const session = {
        id: 1,
        talkbackSessionId: 'talk-1',
        talkbackStarted: false,
        process: { kill() {} },
        targetData: { entity_id: CAMERA },
        buffer: Buffer.alloc(0),
        queue: [],
        sending: false,
        stopped: false,
        stderr: '',
        stats: { windowStartedAt: Date.now(), pcmBytes: 0, droppedChunks: 0, calls: 0, rttTotalMs: 0, rttMaxMs: 0 },
    };
    doorbell.intercom = session;
    const speak = marker => doorbell.enqueuePcm(session, Buffer.alloc(CHUNK_BYTES, marker));
    return { doorbell, session, sent, services, speak };
}

test('speech captured while the call is being answered is not replayed to the door', async () => {
    const { session, sent, speak } = await talkingDoorbell({ unansweredStarts: 2 });
    for (let i = 0; i < 5; i++) {
        speak(1);
        await sleep(60);
    }
    while (!session.talkbackStarted)
        await sleep(20);
    speak(9);
    await sleep(50);

    const bytes = Buffer.concat(sent);
    assert.ok(bytes.length > 0, 'live speech after the answer reaches the door');
    assert.ok(bytes.every(b => b === 9), 'only speech from after the answer is sent');
});

test('a slow HA call leaves at most 300 ms of speech waiting behind it', async () => {
    const { sent, speak } = await talkingDoorbell({ pcmDelayMs: call => call === 0 ? 400 : 0 });
    speak(1);
    await sleep(20);
    for (let i = 2; i <= 9; i++)
        speak(i);
    await sleep(450);

    assert.equal(sent.length, 2);
    assert.ok(sent[1].length <= 3 * CHUNK_BYTES, `backlog sent after the slow call: ${sent[1].length} bytes`);
    assert.equal(sent[1][sent[1].length - 1], 9, 'the newest speech is kept');
});

test('stopping intercom while talk_start is in flight sends talk_stop and drops speech', async () => {
    const { doorbell, sent, services, speak } = await talkingDoorbell({ startDelayMs: 80 });
    speak(1);
    await sleep(20);
    await doorbell.stopIntercom();
    await sleep(100);

    assert.deepEqual(services, ['talk_start', 'talk_stop']);
    assert.equal(sent.length, 0);
});
