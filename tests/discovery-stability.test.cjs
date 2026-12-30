const assert = require('node:assert/strict');
const { test } = require('node:test');
const AbbDoorbellProvider = require('./plugin.cjs');
const { sdk } = require('./plugin.cjs');

function cameraState(stationId, name, opts = {}) {
    const slug = name.toLowerCase().replace(/[^a-z0-9]+/g, '_');
    return {
        entity_id: opts.entityId || `camera.abb_welcome_gateway_${slug}`,
        state: 'idle',
        attributes: {
            friendly_name: `ABB Welcome Gateway ${name}`,
            go2rtc_stream: `abb_${stationId}`,
            lan_rtsp_url: opts.rtspUrl === undefined ? `rtsp://192.168.1.29:18556/abb_${stationId}` : opts.rtspUrl,
            ...(opts.unlockButtonEntityId === null ? {} : {
                unlock_button_entity_id: opts.unlockButtonEntityId || `button.abb_welcome_gateway_${slug}`,
            }),
        },
    };
}

function fullHaStates() {
    return [
        cameraState('100000001', 'Outdoor 1'),
        cameraState('100000002', 'Inner'),
        cameraState('100000003', 'Parking Garage'),
        {
            entity_id: 'switch.abb_welcome_gateway_streaming_enabled',
            state: 'off',
            attributes: { friendly_name: 'ABB Welcome Gateway Streaming enabled' },
        },
        {
            entity_id: 'binary_sensor.abb_welcome_gateway_intercom_ringing',
            state: 'off',
            attributes: { friendly_name: 'ABB Welcome Gateway Intercom Ringing' },
        },
        {
            entity_id: 'image.abb_welcome_gateway_latest_screenshot',
            state: '2026-12-29T22:00:00Z',
            attributes: { friendly_name: 'ABB Welcome Gateway Latest Screenshot' },
        },
    ];
}

function discoveryFixture(initialStates, extraSettings = {}) {
    const provider = Object.create(AbbDoorbellProvider.prototype);
    const settings = new Map([
        ['haBaseUrl', 'http://192.168.1.29:8123'],
        ['haToken', 'test-token'],
        ['deviceRefreshVersion', '2026-05-25-multi-station-media-ids'],
        ...Object.entries(extraSettings),
    ]);
    provider.storage = {
        getItem: key => settings.get(key),
        setItem: (key, value) => settings.set(key, value),
    };
    const warnings = [];
    provider.console = {
        log() {},
        warn(...args) {
            warnings.push(args.join(' '));
        },
        error() {},
    };
    provider.doorbells = new Map();
    provider.locks = new Map();
    provider.deviceNames = new Map();
    provider.streamingSwitch = { refreshState: async () => {} };
    provider.restartPolling = () => {};
    provider.ensureDoorbellScryptedDefaults = async () => {};

    let currentStates = initialStates;
    provider.callHa = async path => {
        if (path === '/api/states')
            return currentStates;
        throw new Error(`Unexpected HA path: ${path}`);
    };

    const published = [];
    const origOnDevicesChanged = sdk.deviceManager.onDevicesChanged;
    const origGetDeviceState = sdk.deviceManager.getDeviceState;
    sdk.deviceManager.onDevicesChanged = async manifest => {
        published.push(manifest);
    };
    sdk.deviceManager.getDeviceState = () => ({ name: '' });

    return {
        provider,
        settings,
        warnings,
        published,
        setStates(next) {
            currentStates = next;
        },
        restore() {
            sdk.deviceManager.onDevicesChanged = origOnDevicesChanged;
            sdk.deviceManager.getDeviceState = origGetDeviceState;
        },
    };
}

test('partial HA startup missing a secondary camera keeps all Scrypted doorbells and locks', async () => {
    const fixture = discoveryFixture(fullHaStates());
    try {
        await fixture.provider.syncDevice();
        fixture.published.length = 0;

        // Simulate HA mid-boot: Parking Garage camera and streaming switch not yet registered.
        fixture.setStates([
            cameraState('100000001', 'Outdoor 1'),
            cameraState('100000002', 'Inner'),
        ]);
        fixture.provider.clearAutoConfig();
        await fixture.provider.syncDevice();

        const rootManifest = fixture.published.find(m => !m.providerNativeId);
        assert.deepEqual(
            Array.from(rootManifest.devices, d => d.nativeId),
            ['front-door', 'station-100000002', 'station-100000003', 'streaming-enabled'],
        );
        const parkingLockManifest = fixture.published.find(m => m.providerNativeId === 'station-100000003');
        assert.deepEqual(
            Array.from(parkingLockManifest.devices, d => d.nativeId),
            ['lock-station-100000003'],
        );
        assert.ok(fixture.warnings.some(w => w.includes('camera.abb_welcome_gateway_parking_garage')));
        assert.equal(fixture.provider.lastDiscoveryRetainedCached, true);
    }
    finally {
        fixture.restore();
    }
});

test('partial HA startup missing the primary camera does not shift front-door onto another station', async () => {
    const fixture = discoveryFixture(fullHaStates());
    try {
        await fixture.provider.syncDevice();
        fixture.published.length = 0;

        // Primary Outdoor 1 hasn't registered yet; only Inner and Parking Garage are visible.
        fixture.setStates([
            cameraState('100000002', 'Inner'),
            cameraState('100000003', 'Parking Garage'),
        ]);
        fixture.provider.clearAutoConfig();
        await fixture.provider.syncDevice();

        const config = await fixture.provider.getAutoConfig();
        assert.equal(config.cameraEntityId, 'camera.abb_welcome_gateway_outdoor_1');
        const rootManifest = fixture.published.find(m => !m.providerNativeId);
        assert.deepEqual(
            Array.from(rootManifest.devices, d => d.nativeId).sort(),
            ['front-door', 'station-100000002', 'station-100000003', 'streaming-enabled'].sort(),
        );
    }
    finally {
        fixture.restore();
    }
});

test('partial HA startup missing unlock_button_entity_id preserves the cached child lock', async () => {
    const fixture = discoveryFixture(fullHaStates());
    try {
        await fixture.provider.syncDevice();
        fixture.published.length = 0;

        fixture.setStates([
            cameraState('100000001', 'Outdoor 1'),
            cameraState('100000002', 'Inner'),
            cameraState('100000003', 'Parking Garage', { unlockButtonEntityId: null }),
        ]);
        fixture.provider.clearAutoConfig();
        await fixture.provider.syncDevice();

        const parkingLockManifest = fixture.published.find(m => m.providerNativeId === 'station-100000003');
        assert.deepEqual(
            Array.from(parkingLockManifest.devices, d => d.nativeId),
            ['lock-station-100000003'],
        );
        assert.equal(fixture.provider.lastDiscoveryRetainedCached, true);
    }
    finally {
        fixture.restore();
    }
});

test('explicit Refresh Discovery removes stations that no longer exist in HA', async () => {
    const fixture = discoveryFixture(fullHaStates());
    try {
        await fixture.provider.syncDevice();
        fixture.published.length = 0;

        fixture.setStates([
            cameraState('100000001', 'Outdoor 1'),
            cameraState('100000002', 'Inner'),
            {
                entity_id: 'switch.abb_welcome_gateway_streaming_enabled',
                state: 'off',
                attributes: { friendly_name: 'ABB Welcome Gateway Streaming enabled' },
            },
        ]);
        await fixture.provider.putSetting('refreshDiscovery', '');

        const rootManifest = fixture.published.find(m => !m.providerNativeId);
        assert.deepEqual(
            Array.from(rootManifest.devices, d => d.nativeId),
            ['front-door', 'station-100000002', 'streaming-enabled'],
        );
        assert.equal(fixture.provider.lastDiscoveryRetainedCached, false);
    }
    finally {
        fixture.restore();
    }
});

test('automatic discovery still adds new stations and updates renamed entity ids without duplicating', async () => {
    const fixture = discoveryFixture(fullHaStates());
    try {
        await fixture.provider.syncDevice();
        fixture.published.length = 0;

        fixture.setStates([
            cameraState('100000001', 'Outdoor 1'),
            cameraState('100000002', 'Inner'),
            cameraState('100000003', 'Garage', { entityId: 'camera.abb_welcome_garage_renamed' }),
            cameraState('100000004', 'Back Gate'),
            {
                entity_id: 'switch.abb_welcome_gateway_streaming_enabled',
                state: 'off',
                attributes: { friendly_name: 'ABB Welcome Gateway Streaming enabled' },
            },
        ]);
        fixture.provider.clearAutoConfig();
        await fixture.provider.syncDevice();

        const rootManifest = fixture.published.find(m => !m.providerNativeId);
        assert.deepEqual(
            Array.from(rootManifest.devices, d => d.nativeId).sort(),
            ['front-door', 'station-100000002', 'station-100000003', 'station-100000004', 'streaming-enabled'].sort(),
        );
        assert.equal(fixture.provider.lastDiscoveryRetainedCached, false);
    }
    finally {
        fixture.restore();
    }
});

test('partial discovery on websocket_connected schedules one follow-up retry and cancels on full discovery', async () => {
    const fixture = discoveryFixture(fullHaStates());
    try {
        await fixture.provider.syncDevice();

        fixture.setStates([
            cameraState('100000001', 'Outdoor 1'),
            cameraState('100000002', 'Inner'),
        ]);
        await fixture.provider.handleHaDiscoveryChanged({ reason: 'websocket_connected' });
        assert.ok(fixture.provider.partialDiscoveryRetryTimer, 'partial discovery should schedule a retry');

        // A retry that still sees partial cameras does not re-arm an infinite retry loop.
        await fixture.provider.handleHaDiscoveryChanged({ reason: 'partial_discovery_retry' });
        assert.equal(fixture.provider.partialDiscoveryRetryTimer, undefined);

        // Full discovery clears retained flag cleanly.
        fixture.setStates(fullHaStates());
        await fixture.provider.handleHaDiscoveryChanged({ reason: 'rtsp_proxy_started' });
        assert.equal(fixture.provider.lastDiscoveryRetainedCached, false);
        assert.equal(fixture.provider.partialDiscoveryRetryTimer, undefined);
    }
    finally {
        fixture.provider.clearPartialDiscoveryRetry();
        fixture.restore();
    }
});
