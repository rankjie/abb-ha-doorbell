import sdk, {
    BinarySensor,
    Camera,
    DeviceProvider,
    FFmpegInput,
    Intercom,
    Lock,
    LockState,
    MediaObject,
    OnOff,
    RequestMediaStreamOptions,
    RequestPictureOptions,
    ResponseMediaStreamOptions,
    ResponsePictureOptions,
    ScryptedDeviceBase,
    ScryptedDeviceType,
    ScryptedInterface,
    ScryptedMimeTypes,
    Setting,
    SettingValue,
    Settings,
    VideoCamera,
} from '@scrypted/sdk';
import { ChildProcess, ChildProcessWithoutNullStreams, spawn } from 'child_process';
import { randomUUID } from 'crypto';
import { AddressInfo, createServer, Server, Socket } from 'net';
import { writeFile } from 'fs/promises';
import { tmpdir } from 'os';
import { join } from 'path';

const WebSocket = require('ws');

const NATIVE_ID = 'front-door';
const STREAMING_SWITCH_NATIVE_ID = 'streaming-enabled';
const LOCK_NATIVE_ID_PREFIX = 'lock-';
// A door opener is momentary: the lock reads unlocked for the station's open time.
const LOCK_RELOCK_MS = 5000;
const AUTO_DISCOVERY_TTL_MS = 30_000;
const PARTIAL_DISCOVERY_RETRY_MS = 5000;
const DEVICE_REFRESH_VERSION = '2026-05-25-multi-station-media-ids';
const LAST_DISCOVERED_CONFIG_STORAGE_KEY = 'lastDiscoveredConfig';
const HA_DISCOVERY_EVENT = 'abb_welcome_discovery_changed';
const HA_RING_EVENT = 'abb_welcome_ring';
const RING_EVENT_DURATION_MS = 30000;
const HOMEKIT_MIXIN_INTERFACE = 'mixin:@scrypted/homekit';
const HOMEKIT_DESTINATION_TYPE = '@scrypted/homekit';
const PREBUFFER_MIXIN_PLUGIN_ID = '@scrypted/prebuffer-mixin';
const HOMEKIT_DEBUG_MODE_KEY = 'homekit:debugMode';
const REQUIRED_HOMEKIT_DEBUG_MODE = ['Transcode Video', 'Transcode Audio'];
const HOMEKIT_TRANSCODING_ENSURE_DELAY_MS = 5000;
const STREAM_AUTO_ARM_SUPPRESS_AFTER_START_MS = 30000;
const DEFAULT_RING_PREVIEW_BLOCK_SECONDS = 45;
const RTSP_FFMPEG_INPUT_OPTIONS = [
    '-analyzeduration',
    '0',
    '-probesize',
    '32768',
    '-fflags',
    'nobuffer',
    '-flags',
    'low_delay',
    '-reorder_queue_size',
    '0',
    '-rtsp_transport',
    'tcp',
    '-f',
    'rtsp',
];
const FALLBACK_JPEG = Buffer.from(
    '/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAP//////////////////////////////////////////////////////////////////////////////////////2wBDAf//////////////////////////////////////////////////////////////////////////////////////wAARCAABAAEDASIAAhEBAxEB/8QAFQABAQAAAAAAAAAAAAAAAAAAAAX/xAAUEAEAAAAAAAAAAAAAAAAAAAAA/9oADAMBAAIQAxAAAAH/xAAUEAEAAAAAAAAAAAAAAAAAAAAA/9oACAEBAAEFAqf/xAAUEQEAAAAAAAAAAAAAAAAAAAAA/9oACAEDAQE/ASP/xAAUEQEAAAAAAAAAAAAAAAAAAAAA/9oACAECAQE/ASP/xAAUEAEAAAAAAAAAAAAAAAAAAAAA/9oACAEBAAY/Al//xAAUEAEAAAAAAAAAAAAAAAAAAAAA/9oACAEBAAE/IV//2gAMAwEAAgADAAAAEP/EFBQRAQAAAAAAAAAAAAAAAAAAABD/2gAIAQMBAT8QH//EFBQRAQAAAAAAAAAAAAAAAAAAABD/2gAIAQIBAT8QH//EFBABAQAAAAAAAAAAAAAAAAAAABD/2gAIAQEAAT8QH//Z',
    'base64',
);

type SettingKey =
    | 'deviceName'
    | 'haBaseUrl'
    | 'haToken'
    | 'rtspUrl'
    | 'cameraEntityId'
    | 'imageEntityId'
    | 'streamingSwitchEntityId'
    | 'ringSensorEntityId'
    | 'stationId'
    | 'pollIntervalMs'
    | 'talkChunkMs'
    | 'appleHomeHubPresent'
    | 'blockAppleHomeHubPreview'
    | 'ringPreviewBlockSeconds'
    | 'blockedHomeKitClientIds';

interface HaState {
    entity_id: string;
    state: string;
    attributes?: Record<string, any>;
}

interface AutoConfig {
    cameraEntityId: string;
    imageEntityId: string;
    streamingSwitchEntityId: string;
    ringSensorEntityId: string;
    stationId: string;
    rtspUrl: string;
    cameras: DiscoveredCamera[];
    summary: string;
}

interface DiscoverAutoConfigOptions {
    allowRemoval?: boolean;
}

interface DiscoveredCamera {
    entityId: string;
    name: string;
    stationId: string;
    rtspUrl: string;
    imageEntityId: string;
    // Absent from discovery cached before locks existed and for stations HA cannot open.
    unlockButtonEntityId?: string;
}

interface IntercomSession {
    id: number;
    talkbackSessionId: string;
    talkbackStarted: boolean;
    process: ChildProcessWithoutNullStreams;
    targetData: Record<string, string>;
    buffer: Buffer;
    queue: Buffer[];
    sending: boolean;
    stopped: boolean;
    stderr: string;
    stats: TalkbackStats;
}

interface TalkbackStats {
    windowStartedAt: number;
    pcmBytes: number;
    droppedChunks: number;
    calls: number;
    rttTotalMs: number;
    rttMaxMs: number;
}

function newTalkbackStats(): TalkbackStats {
    return { windowStartedAt: Date.now(), pcmBytes: 0, droppedChunks: 0, calls: 0, rttTotalMs: 0, rttMaxMs: 0 };
}

// Talkback audio older than this is dropped rather than sent: a backlog
// would otherwise stay in front of live speech for the rest of the call.
const TALK_MAX_QUEUED_MS = 300;
const TALK_START_RETRY_MS = 250;
const TALK_STATS_INTERVAL_MS = 5000;

function normalizeBaseUrl(url: string): string {
    return url.replace(/\/+$/, '');
}

function sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
}

let waitingForRingPicture: Promise<string> | undefined;

/** Writes the waiting-for-ring picture once, for ffmpeg to loop. */
function waitingForRingPicturePath(): Promise<string> {
    if (!waitingForRingPicture) {
        const path = join(tmpdir(), 'abb-ha-doorbell-waiting-for-ring.jpg');
        waitingForRingPicture = writeFile(path, WAITING_FOR_RING_JPEG).then(() => path);
        waitingForRingPicture.catch(() => {
            waitingForRingPicture = undefined;
        });
    }
    return waitingForRingPicture;
}

const FEED_TS_PACKET_BYTES = 188;
const FEED_POLL_MS = 250;
const FEED_LIVE_RETRY_MS = 3000;
const FEED_CONNECT_TIMEOUT_MS = 20000;
// How long the door's source may run before it shows its first picture.
const FEED_LIVE_FIRST_PICTURE_MS = 10000;
// A-law at 8 kHz mono is one byte per sample.
const FEED_AUDIO_BYTES_PER_SECOND = 8000;
const FEED_AUDIO_TICK_MS = 20;
const FEED_AUDIO_PREBUFFER_BYTES = 800;
const FEED_AUDIO_MAX_BUFFER_BYTES = 2400;
const ALAW_SILENCE = 0xd5;

type FeedSource = 'placeholder' | 'live';

export interface RingOnlyFeedOptions {
    ffmpegPath: string;
    placeholderPath: string;
    /** Whether the door rings or is in a call with HA, so it sends video. */
    callActive(): Promise<boolean>;
    /** ffmpeg input arguments for the door's live stream. */
    liveInputArguments(): Promise<string[]>;
    console: { log(...args: any[]): void; warn(...args: any[]): void };
    pollMs?: number;
    liveFirstPictureMs?: number;
}

interface FeedProducer {
    source: FeedSource;
    process: ChildProcess;
    remainder: Buffer;
    stopped: boolean;
    startedAt: number;
    audioServer?: Server;
    /** Runs out when the door's source has shown no picture. */
    firstPicture?: NodeJS.Timeout;
}

function listenOnLoopback(onConnection: (socket: Socket) => void): Promise<Server> {
    return new Promise((resolve, reject) => {
        const server = createServer(onConnection);
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
            server.unref();
            resolve(server);
        });
    });
}

function serverPort(server: Server): number {
    return (server.address() as AddressInfo).port;
}

/**
 * One HomeKit stream for a door that sends video only while it rings or
 * during its call. Video reaches HomeKit's ffmpeg as MPEG-TS over a loopback
 * socket: the waiting-for-ring picture between calls, the door's own video
 * during one, switched as calls start and end. Audio is a separate A-law
 * socket paced in real time: silence, or the door's sound while it sends
 * some. So a viewer who opened the camera before the ring sees and hears the
 * door without reopening it, and the stream outlives the call.
 */
export class RingOnlyFeed {
    private videoServer?: Server;
    private audioServer?: Server;
    private video?: Socket;
    private audio?: Socket;
    private current?: FeedProducer;
    private next?: FeedProducer;
    private doorAudio: Buffer[] = [];
    private doorAudioBytes = 0;
    private doorAudioPlaying = false;
    private audioTimer?: NodeJS.Timeout;
    private audioStartedAt = 0;
    private audioWritten = 0;
    private pollTimer?: NodeJS.Timeout;
    private connectTimer?: NodeJS.Timeout;
    private polling = false;
    private lastLiveAttempt = 0;
    private liveGaveUp = false;
    private closed = false;

    constructor(private options: RingOnlyFeedOptions) {}

    async open(): Promise<string[]> {
        this.videoServer = await listenOnLoopback(socket => this.attach('video', socket));
        try {
            this.audioServer = await listenOnLoopback(socket => this.attach('audio', socket));
        }
        catch (e) {
            this.videoServer.close();
            this.videoServer = undefined;
            throw e;
        }
        this.connectTimer = setTimeout(() => this.close('no viewer connected'), FEED_CONNECT_TIMEOUT_MS);
        this.connectTimer.unref?.();
        return [
            // Video first, audio second. ffmpeg opens its inputs in this order
            // and counts each one's time from its own first packet, then
            // plays the two side by side. ffmpeg 6 also reads two seconds of
            // a raw audio input before it opens the next one: with audio
            // first the door's sound ran that far behind its picture for the
            // whole stream. This way audio begins the moment video is open.
            // The video sources switch, so their timestamps jump: use arrival time.
            '-use_wallclock_as_timestamps',
            '1',
            '-analyzeduration',
            '0',
            // 2 KB holds the SPS; more would wait on the 5 fps picture.
            '-probesize',
            '2048',
            // Not -fflags nobuffer: that drops what the probe read, the
            // picture's key frame with it, and the viewer then decodes nothing
            // until the next one a second later.
            // Decode each frame as it arrives: frame-threaded decoding holds
            // back a frame per thread, seconds at the picture's 5 fps.
            '-flags',
            'low_delay',
            '-f',
            'mpegts',
            '-i',
            `tcp://127.0.0.1:${serverPort(this.videoServer)}`,
            // One packet tells ffmpeg all there is to know about raw A-law;
            // ffmpeg 6 would otherwise read fifty before it starts.
            '-probesize',
            '32',
            '-f',
            'alaw',
            '-ar',
            String(FEED_AUDIO_BYTES_PER_SECOND),
            '-i',
            `tcp://127.0.0.1:${serverPort(this.audioServer)}`,
        ];
    }

    close(reason: string): void {
        if (this.closed)
            return;
        this.closed = true;
        this.options.console.log(`ring-only feed closed: ${reason}`);
        if (this.connectTimer)
            clearTimeout(this.connectTimer);
        if (this.audioTimer)
            clearInterval(this.audioTimer);
        if (this.pollTimer)
            clearInterval(this.pollTimer);
        this.stop(this.current);
        this.stop(this.next);
        this.current = this.next = undefined;
        this.video?.destroy();
        this.audio?.destroy();
        this.videoServer?.close();
        this.audioServer?.close();
    }

    private attach(kind: 'video' | 'audio', socket: Socket): void {
        if (this.closed || this[kind]) {
            socket.destroy();
            return;
        }
        this[kind] = socket;
        socket.setNoDelay(true);
        socket.on('error', () => this.close(`${kind} viewer socket failed`));
        socket.on('close', () => this.close(`${kind} viewer disconnected`));
        if (this.video && this.audio && this.connectTimer)
            clearTimeout(this.connectTimer);
        if (kind === 'video') {
            this.pollTimer = setInterval(() => this.tick(), this.options.pollMs ?? FEED_POLL_MS);
            this.tick();
        }
        else {
            // ffmpeg opens this input right after the video one, so audio
            // paced from now starts in step with the picture.
            this.audioStartedAt = Date.now();
            this.audioWritten = 0;
            this.audioTimer = setInterval(() => this.pumpAudio(), FEED_AUDIO_TICK_MS);
        }
    }

    private async tick(): Promise<void> {
        if (this.polling || this.closed)
            return;
        this.polling = true;
        try {
            let active: boolean;
            try {
                active = await this.options.callActive();
            }
            catch (e) {
                this.options.console.warn('ring-only feed: call state read failed', e);
                if (!this.closed && !this.current && !this.next)
                    await this.switchTo('placeholder');
                return;
            }
            if (this.closed)
                return;
            // A call that showed no picture is left alone until it has ended.
            if (active === false)
                this.liveGaveUp = false;
            const want: FeedSource = active && !this.liveGaveUp ? 'live' : 'placeholder';
            if (this.next) {
                if (this.next.source === want)
                    return;
                this.stop(this.next);
                this.next = undefined;
            }
            if (this.current?.source === want)
                return;
            if (want === 'placeholder' || Date.now() - this.lastLiveAttempt < FEED_LIVE_RETRY_MS) {
                if (want === 'placeholder' || !this.current)
                    await this.switchTo('placeholder');
                return;
            }
            this.lastLiveAttempt = Date.now();
            let inputArguments: string[];
            try {
                inputArguments = await this.options.liveInputArguments();
            }
            catch (e) {
                this.options.console.warn('ring-only feed: live stream unavailable', e);
                if (!this.current)
                    await this.switchTo('placeholder');
                return;
            }
            if (!this.closed && !this.next)
                await this.switchTo('live', inputArguments);
        }
        finally {
            this.polling = false;
        }
    }

    private async switchTo(source: FeedSource, liveInputArguments: string[] = []): Promise<void> {
        if (this.closed)
            return;
        this.stop(this.next);
        const producer: FeedProducer = {
            source,
            process: undefined as any,
            remainder: Buffer.alloc(0),
            stopped: false,
            startedAt: Date.now(),
        };
        this.next = producer;
        let args: string[];
        if (source === 'placeholder') {
            args = [
                '-hide_banner', '-loglevel', 'error',
                '-re', '-loop', '1', '-framerate', '5', '-i', this.options.placeholderPath,
                '-map', '0:v', '-c:v', 'libx264', '-preset', 'ultrafast', '-tune', 'zerolatency',
                '-pix_fmt', 'yuv420p', '-g', '5',
                '-f', 'mpegts', 'pipe:1',
            ];
        }
        else {
            // Copying keeps ffmpeg from waiting for door audio, which only
            // starts once the call is answered.
            producer.audioServer = await listenOnLoopback(socket => {
                socket.on('data', chunk => this.onDoorAudio(producer, chunk));
                socket.on('error', () => {});
            });
            if (this.closed || this.next !== producer) {
                producer.audioServer.close();
                return;
            }
            args = [
                '-hide_banner', '-loglevel', 'error',
                ...liveInputArguments,
                '-map', '0:v:0', '-c:v', 'copy', '-f', 'mpegts', 'pipe:1',
                '-map', '0:a:0', '-c:a', 'copy', '-f', 'alaw',
                `tcp://127.0.0.1:${serverPort(producer.audioServer)}`,
            ];
        }
        const child = spawn(this.options.ffmpegPath, args, { stdio: ['ignore', 'pipe', 'pipe'] });
        producer.process = child;
        if (source === 'live') {
            producer.firstPicture = setTimeout(
                () => this.liveShowedNothing(producer),
                this.options.liveFirstPictureMs ?? FEED_LIVE_FIRST_PICTURE_MS,
            );
            producer.firstPicture.unref?.();
        }
        child.stdout.on('data', (chunk: Buffer) => this.onVideo(producer, chunk));
        child.stderr.on('data', (chunk: Buffer) => {
            const text = chunk.toString().trim();
            if (text && !producer.stopped)
                this.options.console.warn(`ring-only feed ${source} ffmpeg: ${text}`);
        });
        child.on('error', e => this.options.console.warn(`ring-only feed ${source} ffmpeg failed`, e));
        child.on('exit', (code, signal) => this.onExit(producer, code, signal));
    }

    private onVideo(producer: FeedProducer, chunk: Buffer): void {
        if (producer === this.next) {
            // The new source has output: hand over at a packet boundary.
            this.stop(this.current);
            this.current = producer;
            this.next = undefined;
            this.doorAudio = [];
            this.doorAudioBytes = 0;
            this.doorAudioPlaying = false;
            if (producer.firstPicture)
                clearTimeout(producer.firstPicture);
            this.options.console.log(`ring-only feed now shows the ${producer.source === 'live' ? 'live door' : 'waiting-for-ring picture'}`);
        }
        if (producer !== this.current || !this.video)
            return;
        const data = producer.remainder.length ? Buffer.concat([producer.remainder, chunk]) : chunk;
        const whole = data.length - (data.length % FEED_TS_PACKET_BYTES);
        producer.remainder = data.subarray(whole);
        if (whole)
            this.video.write(data.subarray(0, whole));
    }

    private onExit(producer: FeedProducer, code: number | null, signal: NodeJS.Signals | null): void {
        producer.audioServer?.close();
        if (this.closed || producer.stopped)
            return;
        producer.stopped = true;
        this.options.console.log(`ring-only feed ${producer.source} source ended code=${code} signal=${signal || ''}`);
        if (producer.source === 'placeholder' && Date.now() - producer.startedAt < 2000) {
            this.close('the waiting-for-ring picture failed to stream');
            return;
        }
        if (producer === this.next) {
            this.next = undefined;
            if (!this.current)
                this.switchTo('placeholder').catch(e => this.close(`placeholder failed: ${e}`));
            return;
        }
        if (producer === this.current) {
            this.current = undefined;
            // The call ended: show the picture again until the next ring.
            this.switchTo('placeholder').catch(e => this.close(`placeholder failed: ${e}`));
        }
    }

    /** The door's source has run its time without showing a picture. */
    private liveShowedNothing(producer: FeedProducer): void {
        if (this.closed || producer.stopped || producer !== this.next)
            return;
        this.options.console.warn('ring-only feed: the door sent no picture, letting go of its call');
        // A source left waiting holds the door's call for as long as the
        // viewer stays, and nobody else can use the door meanwhile.
        this.liveGaveUp = true;
        this.stop(producer);
        this.next = undefined;
        if (!this.current)
            this.switchTo('placeholder').catch(e => this.close(`placeholder failed: ${e}`));
    }

    private stop(producer?: FeedProducer): void {
        if (!producer || producer.stopped)
            return;
        producer.stopped = true;
        if (producer.firstPicture)
            clearTimeout(producer.firstPicture);
        producer.process?.kill('SIGKILL');
        producer.audioServer?.close();
    }

    private onDoorAudio(producer: FeedProducer, chunk: Buffer): void {
        if (producer !== this.current)
            return;
        this.doorAudio.push(chunk);
        this.doorAudioBytes += chunk.length;
        // Keep latency bounded if the door sends faster than real time.
        while (this.doorAudioBytes > FEED_AUDIO_MAX_BUFFER_BYTES) {
            const drop = Math.min(this.doorAudio[0].length, this.doorAudioBytes - FEED_AUDIO_MAX_BUFFER_BYTES);
            this.takeDoorAudio(Buffer.alloc(drop), drop);
        }
    }

    private takeDoorAudio(into: Buffer, wanted: number): number {
        let filled = 0;
        while (filled < wanted && this.doorAudio.length) {
            const head = this.doorAudio[0];
            const count = Math.min(head.length, wanted - filled);
            head.copy(into, filled, 0, count);
            filled += count;
            if (count === head.length)
                this.doorAudio.shift();
            else
                this.doorAudio[0] = head.subarray(count);
        }
        this.doorAudioBytes -= filled;
        return filled;
    }

    private pumpAudio(): void {
        if (!this.audio || this.closed)
            return;
        const due = Math.floor((Date.now() - this.audioStartedAt) * FEED_AUDIO_BYTES_PER_SECOND / 1000) - this.audioWritten;
        if (due <= 0)
            return;
        const out = Buffer.alloc(due, ALAW_SILENCE);
        if (!this.doorAudioPlaying && this.doorAudioBytes >= FEED_AUDIO_PREBUFFER_BYTES)
            this.doorAudioPlaying = true;
        if (this.doorAudioPlaying && this.takeDoorAudio(out, due) < due)
            this.doorAudioPlaying = false;
        this.audio.write(out);
        this.audioWritten += due;
    }
}

function settingString(value: SettingValue): string {
    if (value === undefined || value === null)
        return '';
    return String(value);
}

function stateValue(value: any): any {
    if (value && typeof value === 'object' && 'value' in value)
        return value.value;
    return value;
}

function isValidRtspUrl(value: unknown): value is string {
    return typeof value === 'string' && value.startsWith('rtsp://') && !value.includes('<');
}

function entityDomain(entityId: string): string {
    return entityId.split('.', 1)[0] || '';
}

function friendlyName(state?: HaState): string {
    return String(state?.attributes?.friendly_name || state?.entity_id || '');
}

function isAbbCamera(state: HaState): boolean {
    if (entityDomain(state.entity_id) !== 'camera')
        return false;
    const attrs = state.attributes || {};
    return state.entity_id.startsWith('camera.abb_welcome_')
        || String(attrs.go2rtc_stream || '').startsWith('abb_');
}

function isAbbEntity(state: HaState, domain: string): boolean {
    if (entityDomain(state.entity_id) !== domain)
        return false;
    return state.entity_id.includes('abb_welcome')
        || friendlyName(state).toLowerCase().includes('abb welcome');
}

function cameraSortScore(state: HaState): string {
    const attrs = state.attributes || {};
    const canUnlock = attrs.can_unlock === false ? 1 : 0;
    const subCamera = attrs.camera_index === undefined ? 0 : 1;
    const outdoor = state.entity_id.includes('outdoor') || friendlyName(state).toLowerCase().includes('outdoor') ? 0 : 1;
    return `${canUnlock}${subCamera}${outdoor}${state.entity_id}`;
}

function stationIdFromCamera(state?: HaState): string {
    const stream = String(state?.attributes?.go2rtc_stream || '');
    const match = /^abb_([^_]+)/.exec(stream);
    return match?.[1] || '';
}

function htmlEscape(value: string): string {
    return value
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
}

function nativeIdSlug(value: string): string {
    return value.toLowerCase().replace(/[^a-z0-9_-]+/g, '_').replace(/^_+|_+$/g, '') || 'unknown';
}

function cameraNativeId(camera: DiscoveredCamera, primaryEntityId: string): string {
    if (camera.entityId === primaryEntityId)
        return NATIVE_ID;
    if (camera.stationId)
        return `station-${nativeIdSlug(camera.stationId)}`;
    return `entity-${nativeIdSlug(camera.entityId)}`;
}

function lockNativeId(camera: DiscoveredCamera, primaryEntityId: string): string {
    return LOCK_NATIVE_ID_PREFIX + cameraNativeId(camera, primaryEntityId);
}

function isStoredDiscoveredCamera(value: any): value is DiscoveredCamera {
    if (!value || typeof value !== 'object')
        return false;
    return typeof value.entityId === 'string'
        && typeof value.name === 'string'
        && typeof value.stationId === 'string'
        && typeof value.rtspUrl === 'string'
        && typeof value.imageEntityId === 'string';
}

function isStoredAutoConfig(value: any): value is AutoConfig {
    if (!value || typeof value !== 'object')
        return false;
    return typeof value.cameraEntityId === 'string'
        && typeof value.imageEntityId === 'string'
        && typeof value.streamingSwitchEntityId === 'string'
        && typeof value.ringSensorEntityId === 'string'
        && typeof value.stationId === 'string'
        && typeof value.rtspUrl === 'string'
        && Array.isArray(value.cameras)
        && value.cameras.length > 0
        && value.cameras.every(isStoredDiscoveredCamera)
        && typeof value.summary === 'string';
}

function cleanCameraName(name: string): string {
    return name
        .replace(/^ABB Welcome\s*/i, '')
        .replace(/^GATEWAY\s*/i, '')
        .replace(/\s+Camera$/i, '')
        .trim() || name || 'ABB Door';
}

function compactRequestMediaStreamOptions(options?: RequestMediaStreamOptions): Record<string, any> {
    const raw = options as any;
    if (!raw || typeof raw !== 'object')
        return {};

    const summary: Record<string, any> = {};
    for (const key of [
        'refresh',
        'id',
        'name',
        'container',
        'tool',
        'source',
        'destination',
        'destinationId',
        'destinationType',
        'prebuffer',
        'prebufferBytes',
    ]) {
        const value = raw[key];
        if (value !== undefined && value !== null)
            summary[key] = value;
    }

    for (const key of ['video', 'audio']) {
        const value = raw[key];
        if (!value || typeof value !== 'object')
            continue;
        summary[key] = {};
        for (const mediaKey of ['codec', 'profile', 'width', 'height', 'fps', 'sampleRate', 'channel', 'bitRate'])
            if (value[mediaKey] !== undefined && value[mediaKey] !== null)
                summary[key][mediaKey] = value[mediaKey];
    }

    if (raw.route && typeof raw.route === 'object') {
        summary.route = {};
        for (const routeKey of ['id', 'name', 'destination', 'destinationId', 'source'])
            if (raw.route[routeKey] !== undefined && raw.route[routeKey] !== null)
                summary.route[routeKey] = raw.route[routeKey];
    }

    if (raw.metadata && typeof raw.metadata === 'object')
        summary.metadataKeys = Object.keys(raw.metadata).sort();

    summary.optionKeys = Object.keys(raw).sort();
    return summary;
}

function isHomeKitStreamRequest(options?: RequestMediaStreamOptions): boolean {
    const raw = options as any;
    if (!raw || typeof raw !== 'object')
        return false;
    return raw.destinationType === HOMEKIT_DESTINATION_TYPE;
}

function redactMediaUrl(url: string): string {
    try {
        const parsed = new URL(url);
        return `${parsed.protocol}//${parsed.host}${parsed.pathname}`;
    }
    catch {
        return url.split('?')[0];
    }
}

function settingStringArray(value: unknown): string[] {
    value = stateValue(value);
    if (Array.isArray(value))
        return value.map(item => String(item));
    if (typeof value === 'string') {
        try {
            const parsed = JSON.parse(value);
            if (Array.isArray(parsed))
                return parsed.map(item => String(item));
        }
        catch {
            return value ? [value] : [];
        }
    }
    return [];
}

function settingList(value: unknown): string[] {
    if (value === undefined || value === null)
        return [];
    return String(value)
        .split(/[\s,;]+/)
        .map(item => item.trim())
        .filter(Boolean);
}

function settingBoolean(value: unknown): boolean {
    value = stateValue(value);
    if (typeof value === 'boolean')
        return value;
    if (typeof value === 'number')
        return value !== 0;
    if (typeof value === 'string')
        return ['1', 'true', 'yes', 'on'].includes(value.trim().toLowerCase());
    return false;
}

function normalizeHomeKitClientId(value: unknown): string {
    return String(value || '').trim().replace(/^::ffff:/, '').toLowerCase();
}

function streamTimingPrefix(deviceName: string, startedAt: number, step: string): string {
    return `[${new Date().toISOString()}] stream timing ${deviceName}: ${step} +${Date.now() - startedAt}ms`;
}

class AbbDoorbellProvider extends ScryptedDeviceBase implements DeviceProvider, Settings {
    private doorbells = new Map<string, AbbDoorbell>();
    private streamingSwitch = new AbbStreamingSwitch(this, STREAMING_SWITCH_NATIVE_ID);
    private locks = new Map<string, AbbDoorLock>();
    private deviceNames = new Map<string, string>();
    private startedAt = Date.now();
    private pollTimer?: NodeJS.Timeout;
    private lastPollWarning = 0;
    private autoConfig?: AutoConfig;
    private autoConfigExpires = 0;
    private autoConfigPromise?: Promise<AutoConfig>;
    private lastDiscoveryRetainedCached = false;
    private partialDiscoveryRetryTimer?: NodeJS.Timeout;
    private syncDevicePromise?: Promise<void>;
    private haEventSocket?: any;
    private haEventReconnectTimer?: NodeJS.Timeout;
    private haEventSocketGeneration = 0;
    private haEventSocketSubscribeId = 0;

    constructor() {
        super();
        this.deviceForNativeId(NATIVE_ID);
        this.syncDevice()
            .then(() => {
                this.restartPolling();
                this.restartHaEventSocket();
            })
            .catch(e => this.console.error('device sync failed', e));
    }

    private deviceForNativeId(nativeId: string): AbbDoorbell {
        let doorbell = this.doorbells.get(nativeId);
        if (!doorbell) {
            doorbell = new AbbDoorbell(this, nativeId);
            this.doorbells.set(nativeId, doorbell);
        }
        return doorbell;
    }

    lockForNativeId(nativeId: string): AbbDoorLock {
        let lock = this.locks.get(nativeId);
        if (!lock) {
            lock = new AbbDoorLock(this, nativeId);
            this.locks.set(nativeId, lock);
        }
        return lock;
    }

    releaseLock(nativeId: string): void {
        this.locks.delete(nativeId);
    }

    async unlockButtonEntityId(nativeId: string): Promise<string> {
        const config = await this.getAutoConfig();
        const camera = config.cameras.find(item =>
            item.unlockButtonEntityId && lockNativeId(item, config.cameraEntityId) === nativeId);
        if (!camera?.unlockButtonEntityId)
            throw new Error(`No ABB Welcome door button is mapped to Scrypted lock ${nativeId}`);
        return camera.unlockButtonEntityId;
    }

    getSetting(key: SettingKey): string {
        const value = this.storage.getItem(key);
        if (value !== undefined && value !== null)
            return value;

        const existingBlockedClients = settingList(this.storage.getItem('blockedHomeKitClientIds')).length > 0;
        const defaults: Record<SettingKey, string> = {
            deviceName: 'Front Door',
            haBaseUrl: '',
            haToken: '',
            rtspUrl: '',
            cameraEntityId: '',
            imageEntityId: '',
            streamingSwitchEntityId: '',
            ringSensorEntityId: '',
            stationId: '',
            pollIntervalMs: '750',
            talkChunkMs: '100',
            appleHomeHubPresent: existingBlockedClients ? 'true' : 'false',
            blockAppleHomeHubPreview: existingBlockedClients ? 'true' : 'false',
            ringPreviewBlockSeconds: String(DEFAULT_RING_PREVIEW_BLOCK_SECONDS),
            blockedHomeKitClientIds: '',
        };
        return defaults[key];
    }

    async putSetting(key: string, value: SettingValue): Promise<void> {
        if (key === 'refreshDiscovery') {
            this.clearPartialDiscoveryRetry();
            this.clearAutoConfig();
            await this.getAutoConfig({ allowRemoval: true });
            await this.syncDevice();
            this.restartPolling();
            return;
        }
        this.storage.setItem(key, settingString(value));
        if (key === 'deviceName')
            await this.syncDevice();
        if ([
            'haBaseUrl',
            'haToken',
            'rtspUrl',
            'cameraEntityId',
            'imageEntityId',
            'streamingSwitchEntityId',
            'ringSensorEntityId',
            'stationId',
        ].includes(key)) {
            this.clearAutoConfig();
        }
        if (key === 'cameraEntityId')
            await this.syncDevice();
        if (key === 'haBaseUrl' || key === 'haToken')
            this.restartHaEventSocket();
        if (key === 'pollIntervalMs' || key === 'haBaseUrl' || key === 'haToken' || key === 'ringSensorEntityId')
            this.restartPolling();
    }

    async getSettings(): Promise<Setting[]> {
        const discovery = await this.discoveryStatusSetting();
        let config: AutoConfig | undefined;
        try {
            if (this.getSetting('haBaseUrl') && this.getSetting('haToken'))
                config = await this.getAutoConfig();
        }
        catch {
            config = undefined;
        }
        const cameraChoices = config?.cameras.map(camera => camera.entityId) || [];
        return [
            {
                key: 'deviceName',
                title: 'Device Name',
                group: 'Doorbell',
                type: 'string',
                value: this.getSetting('deviceName'),
            },
            {
                key: 'haBaseUrl',
                title: 'Home Assistant URL',
                group: 'Connection',
                type: 'string',
                value: this.getSetting('haBaseUrl'),
                placeholder: 'http://homeassistant.local:8123',
            },
            {
                key: 'haToken',
                title: 'Home Assistant Token',
                group: 'Connection',
                type: 'password',
                value: this.getSetting('haToken'),
            },
            discovery,
            {
                key: 'refreshDiscovery',
                title: 'Refresh Discovery',
                group: 'Connection',
                type: 'button',
                description: 'Re-read ABB Welcome entities from Home Assistant and remove stations that no longer exist.',
            },
            {
                key: 'rtspUrl',
                title: 'Fallback RTSP URL',
                group: 'Advanced Overrides',
                type: 'string',
                value: this.getSetting('rtspUrl'),
                placeholder: 'Auto-discovered from the HA camera lan_rtsp_url attribute',
            },
            {
                key: 'cameraEntityId',
                title: 'Primary Door Station',
                group: 'Doorbell',
                type: 'string',
                value: this.getSetting('cameraEntityId'),
                choices: cameraChoices,
                combobox: true,
                placeholder: config?.cameraEntityId || 'Auto',
                description: 'Leave blank to keep the first unlock-capable ABB Welcome camera on the existing front-door device. Other discovered stations are exposed as additional doorbells.',
            },
            {
                key: 'imageEntityId',
                title: 'Snapshot Image Entity Override',
                group: 'Advanced Overrides',
                type: 'string',
                value: this.getSetting('imageEntityId'),
                placeholder: 'Auto',
            },
            {
                key: 'streamingSwitchEntityId',
                title: 'Streaming Switch Entity Override',
                group: 'Advanced Overrides',
                type: 'string',
                value: this.getSetting('streamingSwitchEntityId'),
                placeholder: 'Auto',
            },
            {
                key: 'ringSensorEntityId',
                title: 'Ring Sensor Entity Override',
                group: 'Advanced Overrides',
                type: 'string',
                value: this.getSetting('ringSensorEntityId'),
                placeholder: 'Auto',
            },
            {
                key: 'stationId',
                title: 'Station ID Override',
                group: 'Advanced Overrides',
                type: 'string',
                value: this.getSetting('stationId'),
                placeholder: 'Auto',
            },
            {
                key: 'pollIntervalMs',
                title: 'Ring Poll Interval',
                group: 'Advanced Overrides',
                type: 'integer',
                value: Number(this.getSetting('pollIntervalMs')),
                range: [250, 5000],
            },
            {
                key: 'talkChunkMs',
                title: 'Talkback Chunk Size',
                group: 'Advanced Overrides',
                type: 'integer',
                value: Number(this.getSetting('talkChunkMs')),
                range: [40, 250],
            },
            {
                key: 'appleHomeHubPresent',
                title: 'Apple TV / Home Hub Present',
                group: 'HomeKit Pickup Safety',
                type: 'boolean',
                value: this.appleHomeHubPresent(),
                description: 'Enable this if Apple Home uses an Apple TV or HomePod as a Home Hub.',
            },
            {
                key: 'appleHomeHubNotice',
                title: 'Apple TV Preview Warning',
                group: 'HomeKit Pickup Safety',
                type: 'html',
                readonly: true,
                value: this.appleHomeHubPresent()
                    ? 'Apple TV and some Home Hubs may open a local doorbell preview immediately after a ring. ABB Welcome calls are exclusive, so this can occupy the intercom before a person answers. If you use this safety mode, assign the hub a fixed LAN IP, enter it below, and keep Scrypted Rebroadcast/Prebuffer disabled for these doorbells.'
                    : 'Leave this off if this Apple Home has no Apple TV/Home Hub. If you add one later, enable this section and enter its fixed LAN IP if ring previews auto-open the intercom.',
            },
            {
                key: 'blockAppleHomeHubPreview',
                title: 'Block Apple TV Preview Pickup',
                group: 'HomeKit Pickup Safety',
                type: 'boolean',
                value: this.blockAppleHomeHubPreviewSetting(),
                description: 'Reject matching local HomeKit preview streams during a ring. Manual Home app viewing and remote viewing through the Home Hub remain allowed. Not applied while the HA option "Preview a ringing call without answering" is on.',
            },
            {
                key: 'blockedHomeKitClientIds',
                title: 'Apple TV / Home Hub IPs',
                group: 'HomeKit Pickup Safety',
                type: 'string',
                value: this.getSetting('blockedHomeKitClientIds'),
                placeholder: '192.168.1.50, 192.168.1.51',
                description: 'Comma-separated fixed LAN IPs reported as HomeKit destinationId. Leave blank to disable preview blocking.',
            },
            {
                key: 'ringPreviewBlockSeconds',
                title: 'Ring Preview Block Window',
                group: 'HomeKit Pickup Safety',
                type: 'integer',
                value: Number(this.getSetting('ringPreviewBlockSeconds')) || DEFAULT_RING_PREVIEW_BLOCK_SECONDS,
                range: [0, 180],
                description: 'Seconds after a ring event during which the listed Apple TV/Home Hub IPs may not auto-open the intercom stream.',
            },
        ];
    }

    private clearAutoConfig(): void {
        this.autoConfig = undefined;
        this.autoConfigExpires = 0;
        this.autoConfigPromise = undefined;
    }

    private async discoveryStatusSetting(): Promise<Setting> {
        if (!this.getSetting('haBaseUrl') || !this.getSetting('haToken')) {
            return {
                key: 'discoveryStatus',
                title: 'Discovery Status',
                group: 'Connection',
                type: 'html',
                readonly: true,
                value: 'Enter the Home Assistant URL and a long-lived access token. ABB Welcome entities will be detected automatically.',
            };
        }
        try {
            const config = await this.getAutoConfig();
            return {
                key: 'discoveryStatus',
                title: 'Discovery Status',
                group: 'Connection',
                type: 'html',
                readonly: true,
                value: config.summary,
            };
        }
        catch (e) {
            return {
                key: 'discoveryStatus',
                title: 'Discovery Status',
                group: 'Connection',
                type: 'html',
                readonly: true,
                value: `Automatic discovery failed: ${e instanceof Error ? e.message : String(e)}`,
            };
        }
    }

    async getAutoConfig(options?: DiscoverAutoConfigOptions): Promise<AutoConfig> {
        const allowRemoval = options?.allowRemoval === true;
        const now = Date.now();
        if (!allowRemoval && this.autoConfig && now < this.autoConfigExpires)
            return this.autoConfig;
        if (!allowRemoval && this.autoConfigPromise)
            return this.autoConfigPromise;
        const promise = this.discoverAutoConfig({ allowRemoval })
            .then(config => {
                this.autoConfig = config;
                this.autoConfigExpires = Date.now() + AUTO_DISCOVERY_TTL_MS;
                this.saveLastGoodAutoConfig(config);
                return config;
            })
            .finally(() => {
                if (this.autoConfigPromise === promise)
                    this.autoConfigPromise = undefined;
            });
        this.autoConfigPromise = promise;
        return promise;
    }

    private clearPartialDiscoveryRetry(): void {
        if (this.partialDiscoveryRetryTimer) {
            clearTimeout(this.partialDiscoveryRetryTimer);
            this.partialDiscoveryRetryTimer = undefined;
        }
    }

    private schedulePartialDiscoveryRetry(): void {
        this.clearPartialDiscoveryRetry();
        this.partialDiscoveryRetryTimer = setTimeout(() => {
            this.partialDiscoveryRetryTimer = undefined;
            this.handleHaDiscoveryChanged({ reason: 'partial_discovery_retry' })
                .catch(e => this.console?.warn('partial discovery retry failed', e));
        }, PARTIAL_DISCOVERY_RETRY_MS);
        this.partialDiscoveryRetryTimer.unref?.();
    }

    private saveLastGoodAutoConfig(config: AutoConfig): void {
        if (!config.cameras.length)
            return;
        this.storage.setItem(LAST_DISCOVERED_CONFIG_STORAGE_KEY, JSON.stringify(config));
    }

    private getLastGoodAutoConfig(): AutoConfig | undefined {
        const raw = this.storage.getItem(LAST_DISCOVERED_CONFIG_STORAGE_KEY);
        if (!raw)
            return undefined;
        try {
            const parsed = JSON.parse(raw);
            if (isStoredAutoConfig(parsed))
                return parsed;
            this.console?.warn('stored ABB discovery cache is invalid; ignoring it');
        }
        catch (e) {
            this.console?.warn('stored ABB discovery cache could not be parsed; ignoring it', e);
        }
        return undefined;
    }

    async refreshAutoConfig(): Promise<AutoConfig> {
        this.clearAutoConfig();
        return this.getAutoConfig();
    }

    private restartHaEventSocket(): void {
        this.stopHaEventSocket();
        this.startHaEventSocket();
    }

    private stopHaEventSocket(): void {
        this.haEventSocketGeneration++;
        this.clearPartialDiscoveryRetry();
        if (this.haEventReconnectTimer) {
            clearTimeout(this.haEventReconnectTimer);
            this.haEventReconnectTimer = undefined;
        }
        if (this.haEventSocket) {
            const socket = this.haEventSocket;
            this.haEventSocket = undefined;
            try {
                socket.close();
            }
            catch {
                // ignore close failures from an already-closing socket
            }
        }
    }

    private startHaEventSocket(): void {
        if (!this.getSetting('haBaseUrl') || !this.getSetting('haToken'))
            return;

        const generation = ++this.haEventSocketGeneration;
        let url: string;
        try {
            url = this.haWebSocketUrl();
        }
        catch (e) {
            this.console.warn('HA event socket URL is invalid', e);
            return;
        }

        const socket = new WebSocket(url);
        this.haEventSocket = socket;

        socket.on('message', (message: Buffer | string) => {
            this.handleHaEventSocketMessage(socket, generation, message).catch(e => this.console.warn('HA event socket message failed', e));
        });
        socket.on('close', () => {
            if (this.haEventSocket === socket)
                this.haEventSocket = undefined;
            this.scheduleHaEventSocketReconnect(generation);
        });
        socket.on('error', (e: Error) => {
            if (this.haEventSocket === socket)
                this.console.warn('HA event socket error', e.message || e);
        });
    }

    private haWebSocketUrl(): string {
        const base = new URL(normalizeBaseUrl(this.getSetting('haBaseUrl')));
        base.protocol = base.protocol === 'https:' ? 'wss:' : 'ws:';
        base.pathname = `${base.pathname.replace(/\/+$/, '')}/api/websocket`;
        base.search = '';
        base.hash = '';
        return base.toString();
    }

    private scheduleHaEventSocketReconnect(generation: number): void {
        if (generation !== this.haEventSocketGeneration)
            return;
        if (!this.getSetting('haBaseUrl') || !this.getSetting('haToken'))
            return;
        if (this.haEventReconnectTimer)
            return;
        this.haEventReconnectTimer = setTimeout(() => {
            this.haEventReconnectTimer = undefined;
            if (generation === this.haEventSocketGeneration)
                this.startHaEventSocket();
        }, 15000);
    }

    private async handleHaEventSocketMessage(socket: any, generation: number, message: Buffer | string): Promise<void> {
        if (generation !== this.haEventSocketGeneration)
            return;

        let payload: any;
        try {
            payload = JSON.parse(message.toString());
        }
        catch {
            return;
        }

        if (payload.type === 'auth_required') {
            socket.send(JSON.stringify({
                type: 'auth',
                access_token: this.getSetting('haToken'),
            }));
            return;
        }

        if (payload.type === 'auth_invalid') {
            this.console.warn('HA event socket authentication failed');
            try {
                socket.close();
            }
            catch {
                // ignore close failures
            }
            return;
        }

        if (payload.type === 'auth_ok') {
            for (const eventType of [HA_DISCOVERY_EVENT, HA_RING_EVENT]) {
                const id = ++this.haEventSocketSubscribeId;
                socket.send(JSON.stringify({
                    id,
                    type: 'subscribe_events',
                    event_type: eventType,
                }));
            }
            await this.handleHaDiscoveryChanged({ reason: 'websocket_connected' });
            return;
        }

        if (payload.type === 'result' && payload.success === false) {
            this.console.warn('HA event subscription failed', payload.error || payload);
            return;
        }

        if (payload.type === 'event' && payload.event?.event_type === HA_DISCOVERY_EVENT) {
            await this.handleHaDiscoveryChanged(payload.event.data || {});
        }
        if (payload.type === 'event' && payload.event?.event_type === HA_RING_EVENT) {
            await this.handleHaRing(payload.event.data || {});
        }
    }

    private async handleHaDiscoveryChanged(data: Record<string, any>): Promise<void> {
        const reason = String(data.reason || 'unknown');
        this.console.log(`HA ABB discovery changed: ${reason}`);
        this.clearPartialDiscoveryRetry();
        this.clearAutoConfig();
        await this.getAutoConfig()
            .then(() => this.syncDevice())
            .then(() => this.restartPolling())
            .then(() => {
                if (this.lastDiscoveryRetainedCached && reason !== 'partial_discovery_retry')
                    this.schedulePartialDiscoveryRetry();
            })
            .catch(e => this.console.warn('HA discovery refresh after event failed', e));
    }

    private async handleHaRing(data: Record<string, any>): Promise<void> {
        const stationId = String(data.station_id || data.caller_user || '').trim();
        const nativeId = await this.nativeIdForStation(stationId);
        this.deviceForNativeId(nativeId).triggerRing(RING_EVENT_DURATION_MS);
    }

    async getResolvedConfig(): Promise<AutoConfig> {
        const auto = await this.getAutoConfig();
        const manualStationId = this.getSetting('stationId').trim();
        const manualRtspUrl = this.getSetting('rtspUrl').trim();
        return {
            ...auto,
            stationId: manualStationId || auto.stationId,
            rtspUrl: manualRtspUrl || auto.rtspUrl,
        };
    }

    async getResolvedConfigForNativeId(nativeId: string): Promise<AutoConfig> {
        if (nativeId === NATIVE_ID)
            return this.getResolvedConfig();

        const auto = await this.getAutoConfig();
        const camera = auto.cameras.find(item => cameraNativeId(item, auto.cameraEntityId) === nativeId);
        if (!camera)
            throw new Error(`No ABB Welcome camera is mapped to Scrypted device ${nativeId}`);

        const manualRtspUrl = this.getSetting('rtspUrl').trim();
        const manualImageEntityId = this.getSetting('imageEntityId').trim();
        return {
            ...auto,
            cameraEntityId: camera.entityId,
            imageEntityId: manualImageEntityId || camera.imageEntityId,
            stationId: camera.stationId,
            rtspUrl: camera.rtspUrl || manualRtspUrl || auto.rtspUrl,
        };
    }

    private async nativeIdForStation(stationId: string): Promise<string> {
        if (!stationId)
            return NATIVE_ID;
        const config = await this.getAutoConfig();
        const camera = config.cameras.find(item => item.stationId === stationId);
        return camera ? cameraNativeId(camera, config.cameraEntityId) : NATIVE_ID;
    }

    private async discoverAutoConfig(options?: DiscoverAutoConfigOptions): Promise<AutoConfig> {
        const allowRemoval = options?.allowRemoval === true;
        const states = await this.callHa('/api/states') as HaState[];
        if (!Array.isArray(states))
            throw new Error('Home Assistant did not return a state list');

        const cameras = states.filter(isAbbCamera).sort((a, b) => cameraSortScore(a).localeCompare(cameraSortScore(b)));
        if (!cameras.length)
            throw new Error('No ABB Welcome camera entity was found in Home Assistant');

        const liveCameras: DiscoveredCamera[] = cameras.map(state => ({
            entityId: state.entity_id,
            name: friendlyName(state),
            stationId: stationIdFromCamera(state),
            rtspUrl: isValidRtspUrl(state.attributes?.lan_rtsp_url) ? state.attributes.lan_rtsp_url : '',
            imageEntityId: this.findImageEntityForCamera(states, state)?.entity_id || '',
            unlockButtonEntityId: typeof state.attributes?.unlock_button_entity_id === 'string'
                ? state.attributes.unlock_button_entity_id
                : undefined,
        }));

        const previous = allowRemoval ? undefined : this.getLastGoodAutoConfig();
        const previousCameras = previous?.cameras || [];
        const previousStationCounts = new Map<string, number>();
        for (const item of previousCameras) {
            if (item.stationId)
                previousStationCounts.set(item.stationId, (previousStationCounts.get(item.stationId) || 0) + 1);
        }
        const liveStationCounts = new Map<string, number>();
        for (const item of liveCameras) {
            if (item.stationId)
                liveStationCounts.set(item.stationId, (liveStationCounts.get(item.stationId) || 0) + 1);
        }
        const previousByEntityId = new Map(previousCameras.map(item => [item.entityId, item]));
        const matchedPrevious = new Set<DiscoveredCamera>();
        let matchedPrimaryEntityId = '';
        let retainedLock = false;

        const discoveredCameras: DiscoveredCamera[] = liveCameras.map(live => {
            let prev = previousByEntityId.get(live.entityId);
            if (!prev && live.stationId
                && previousStationCounts.get(live.stationId) === 1
                && liveStationCounts.get(live.stationId) === 1) {
                prev = previousCameras.find(item => item.stationId === live.stationId);
            }
            if (!prev)
                return live;

            matchedPrevious.add(prev);
            if (previous && prev.entityId === previous.cameraEntityId)
                matchedPrimaryEntityId = live.entityId;
            if (!live.unlockButtonEntityId && prev.unlockButtonEntityId)
                retainedLock = true;
            return {
                ...live,
                rtspUrl: live.rtspUrl || prev.rtspUrl,
                imageEntityId: live.imageEntityId || prev.imageEntityId,
                unlockButtonEntityId: live.unlockButtonEntityId || prev.unlockButtonEntityId,
            };
        });

        const retainedCameras: DiscoveredCamera[] = [];
        for (const prev of previousCameras) {
            if (!matchedPrevious.has(prev)) {
                discoveredCameras.push(prev);
                retainedCameras.push(prev);
            }
        }

        const manualCamera = this.getSetting('cameraEntityId').trim();
        const primaryCamera = discoveredCameras.find(item => item.entityId === manualCamera)
            || (!allowRemoval && matchedPrimaryEntityId
                ? discoveredCameras.find(item => item.entityId === matchedPrimaryEntityId)
                : undefined)
            || (!allowRemoval && previous?.cameraEntityId
                ? discoveredCameras.find(item => item.entityId === previous.cameraEntityId)
                : undefined)
            || discoveredCameras[0];

        const image = this.findConfiguredOrAutoState(
            states,
            'imageEntityId',
            state => isAbbEntity(state, 'image') && state.entity_id.includes('latest_screenshot'),
        ) || this.findConfiguredOrAutoState(
            states,
            'imageEntityId',
            state => isAbbEntity(state, 'image'),
        );
        const streamingSwitch = this.findConfiguredOrAutoState(
            states,
            'streamingSwitchEntityId',
            state => isAbbEntity(state, 'switch') && state.entity_id.includes('streaming_enabled'),
        );
        const ringSensor = this.findConfiguredOrAutoState(
            states,
            'ringSensorEntityId',
            state => isAbbEntity(state, 'binary_sensor') && (
                state.entity_id.includes('ring')
                || state.entity_id.includes('intercom')
                || friendlyName(state).toLowerCase().includes('ring')
            ),
        );

        const imageEntityId = image?.entity_id || (!allowRemoval ? previous?.imageEntityId || '' : '');
        const streamingSwitchEntityId = streamingSwitch?.entity_id || (!allowRemoval ? previous?.streamingSwitchEntityId || '' : '');
        const ringSensorEntityId = ringSensor?.entity_id || (!allowRemoval ? previous?.ringSensorEntityId || '' : '');
        const retainedStreamingSwitch = !streamingSwitch && !!streamingSwitchEntityId;

        this.lastDiscoveryRetainedCached = retainedCameras.length > 0 || retainedLock || retainedStreamingSwitch;
        if (retainedCameras.length) {
            this.console?.warn(
                `HA discovery returned ${liveCameras.length} camera(s), missing previously discovered ` +
                `${retainedCameras.map(item => item.entityId).join(', ')}; keeping cached device(s) to preserve ` +
                'Scrypted/HomeKit identities (use Refresh Discovery to remove deleted stations)',
            );
        }

        const rtspUrl = primaryCamera.rtspUrl;
        const stationId = primaryCamera.stationId;
        const retainedIds = new Set(retainedCameras.map(item => item.entityId));
        const cameraList = discoveredCameras
            .map(item => `${htmlEscape(item.name)} (${htmlEscape(item.entityId)})${retainedIds.has(item.entityId) ? ' [cached]' : ''}`)
            .join('<br>');
        const summary = [
            `Selected camera: ${htmlEscape(primaryCamera.entityId)}`,
            `Discovered cameras: ${discoveredCameras.length}`,
            cameraList || 'No camera list available',
            streamingSwitchEntityId ? `Streaming switch: ${htmlEscape(streamingSwitchEntityId)}` : 'Streaming switch: not found',
            ringSensorEntityId ? `Ring sensor: ${htmlEscape(ringSensorEntityId)}` : 'Ring sensor: not found',
            imageEntityId ? `Snapshot image: ${htmlEscape(imageEntityId)}` : 'Snapshot image: camera snapshot fallback',
            rtspUrl ? `RTSP: ${htmlEscape(rtspUrl)}` : 'RTSP: waiting for HA lan_rtsp_url',
        ].join('<br>');

        return {
            cameraEntityId: primaryCamera.entityId,
            imageEntityId,
            streamingSwitchEntityId,
            ringSensorEntityId,
            stationId,
            rtspUrl,
            cameras: discoveredCameras,
            summary,
        };
    }

    private findConfiguredOrAutoState(
        states: HaState[],
        key: SettingKey,
        predicate: (state: HaState) => boolean,
    ): HaState | undefined {
        const configured = this.getSetting(key).trim();
        if (configured) {
            const found = states.find(state => state.entity_id === configured);
            if (found)
                return found;
        }
        return states.find(predicate);
    }

    private findImageEntityForCamera(states: HaState[], camera: HaState): HaState | undefined {
        const stationId = stationIdFromCamera(camera);
        const cameraName = cleanCameraName(friendlyName(camera)).toLowerCase();
        const cameraKey = camera.entity_id.replace(/^camera\./, '').toLowerCase();

        return states.find(state => {
            if (!isAbbEntity(state, 'image'))
                return false;
            const entityId = state.entity_id.toLowerCase();
            const name = cleanCameraName(friendlyName(state)).toLowerCase();
            return (stationId && entityId.includes(stationId.toLowerCase()))
                || (cameraKey && entityId.includes(cameraKey))
                || (cameraName && name.includes(cameraName));
        });
    }

    async getDevice(nativeId: string): Promise<AbbDoorbell | AbbStreamingSwitch> {
        if (nativeId === STREAMING_SWITCH_NATIVE_ID)
            return this.streamingSwitch;
        return this.deviceForNativeId(nativeId);
    }

    async releaseDevice(_id: string, _nativeId: string): Promise<void> {
        if (_nativeId === STREAMING_SWITCH_NATIVE_ID)
            return;
        await this.deviceForNativeId(_nativeId).stopIntercom();
    }

    private doorbellInterfaces(nativeId: string, hasLock: boolean): ScryptedInterface[] {
        const interfaces = [
            ScryptedInterface.VideoCamera,
            ScryptedInterface.Camera,
            ScryptedInterface.Intercom,
            ScryptedInterface.BinarySensor,
        ];
        // The lock is the doorbell's child so HomeKit can merge it into the
        // doorbell accessory, the way it merges a camera's light.
        if (hasLock)
            interfaces.push(ScryptedInterface.DeviceProvider);
        if (nativeId === NATIVE_ID)
            interfaces.push(ScryptedInterface.Settings);
        return interfaces;
    }

    private updateVisibleDeviceName(nativeId: string, name: string): void {
        try {
            const state = sdk.deviceManager.getDeviceState(nativeId);
            const current = String(state.name || '').trim();
            const globalName = this.getSetting('deviceName').trim() || 'Front Door';
            if (
                !current
                || /^GATEWAY\s+/i.test(current)
                || (nativeId !== NATIVE_ID && (current === globalName || current === 'Front Door'))
            ) {
                state.name = name;
            }
        }
        catch (e) {
            this.console.warn(`failed to update device name for ${nativeId}`, e);
        }
    }

    async syncDevice(): Promise<void> {
        const previous = this.syncDevicePromise || Promise.resolve();
        const run = previous.catch(() => {}).then(() => this.runSyncDevice());
        this.syncDevicePromise = run;
        try {
            await run;
        }
        finally {
            if (this.syncDevicePromise === run)
                this.syncDevicePromise = undefined;
        }
    }

    private async runSyncDevice(): Promise<void> {
        const configuredName = this.getSetting('deviceName');
        const needsRefresh = this.storage.getItem('deviceRefreshVersion') !== DEVICE_REFRESH_VERSION;
        let config: AutoConfig | undefined;
        try {
            if (this.getSetting('haBaseUrl') && this.getSetting('haToken'))
                config = await this.getAutoConfig();
        }
        catch (e) {
            this.console.warn('device discovery sync failed', e);
            config = this.getLastGoodAutoConfig();
            if (config) {
                this.console.warn(
                    `using cached ABB discovery with ${config.cameras.length} camera(s) ` +
                    'to preserve Scrypted device identities until Home Assistant discovery recovers',
                );
            }
        }

        this.deviceNames.clear();
        const cameras = config?.cameras.length ? config.cameras : [];
        const lockOwners = new Set(cameras
            .filter(camera => camera.unlockButtonEntityId)
            .map(camera => cameraNativeId(camera, config!.cameraEntityId)));
        const devices = cameras.map(camera => {
            const nativeId = cameraNativeId(camera, config!.cameraEntityId);
            const defaultName = cleanCameraName(camera.name);
            const name = nativeId === NATIVE_ID
                ? (configuredName || defaultName || 'Front Door')
                : defaultName;
            this.deviceNames.set(nativeId, name);
            this.deviceForNativeId(nativeId);
            return {
                nativeId,
                name,
                type: ScryptedDeviceType.Doorbell,
                interfaces: this.doorbellInterfaces(nativeId, lockOwners.has(nativeId)),
                refresh: needsRefresh,
                info: {
                    manufacturer: 'ABB',
                    model: 'Welcome via Home Assistant',
                    ip: normalizeBaseUrl(this.getSetting('haBaseUrl')).replace(/^https?:\/\//, ''),
                },
            };
        });

        if (!devices.length) {
            this.deviceNames.set(NATIVE_ID, configuredName || 'Front Door');
            this.deviceForNativeId(NATIVE_ID);
            devices.push({
                nativeId: NATIVE_ID,
                name: configuredName || 'Front Door',
                type: ScryptedDeviceType.Doorbell,
                interfaces: this.doorbellInterfaces(NATIVE_ID, false),
                refresh: needsRefresh,
                info: {
                    manufacturer: 'ABB',
                    model: 'Welcome via Home Assistant',
                    ip: normalizeBaseUrl(this.getSetting('haBaseUrl')).replace(/^https?:\/\//, ''),
                },
            });
        }

        if (config?.streamingSwitchEntityId) {
            devices.push({
                nativeId: STREAMING_SWITCH_NATIVE_ID,
                name: 'Streaming Enabled',
                type: ScryptedDeviceType.Switch,
                interfaces: [
                    ScryptedInterface.OnOff,
                ],
                refresh: needsRefresh,
                info: {
                    manufacturer: 'ABB',
                    model: 'Welcome via Home Assistant',
                    ip: normalizeBaseUrl(this.getSetting('haBaseUrl')).replace(/^https?:\/\//, ''),
                },
            });
            this.streamingSwitch.refreshState()
                .catch(e => this.console.warn('streaming switch state refresh failed', e));
        }

        await sdk.deviceManager.onDevicesChanged({
            devices,
        });
        const locks = [];
        for (const doorbell of devices) {
            if (doorbell.type !== ScryptedDeviceType.Doorbell)
                continue;
            const lock = lockOwners.has(doorbell.nativeId)
                ? {
                    nativeId: LOCK_NATIVE_ID_PREFIX + doorbell.nativeId,
                    name: `${doorbell.name} Lock`,
                    type: ScryptedDeviceType.Lock,
                    interfaces: [
                        ScryptedInterface.Lock,
                    ],
                    refresh: needsRefresh,
                    info: doorbell.info,
                }
                : undefined;
            if (lock) {
                this.deviceNames.set(lock.nativeId, lock.name);
                locks.push(lock);
            }
            await sdk.deviceManager.onDevicesChanged({
                providerNativeId: doorbell.nativeId,
                devices: lock ? [lock] : [],
            });
        }
        if (needsRefresh)
            this.storage.setItem('deviceRefreshVersion', DEVICE_REFRESH_VERSION);
        for (const device of devices)
            this.updateVisibleDeviceName(device.nativeId, device.name);
        for (const lock of locks) {
            this.updateVisibleDeviceName(lock.nativeId, lock.name);
            this.lockForNativeId(lock.nativeId).reportInitialState();
        }
        for (const device of devices) {
            if (device.type !== ScryptedDeviceType.Doorbell)
                continue;
            this.ensureDoorbellScryptedDefaults(device.nativeId)
                .catch(e => this.console.warn(`Scrypted default setup failed for ${device.name}`, e));
            const timer = setTimeout(() => {
                this.ensureDoorbellScryptedDefaults(device.nativeId)
                    .catch(e => this.console.warn(`delayed Scrypted default setup failed for ${device.name}`, e));
            }, HOMEKIT_TRANSCODING_ENSURE_DELAY_MS);
            timer.unref?.();
        }
    }

    private async ensureDoorbellScryptedDefaults(nativeId: string): Promise<void> {
        await this.ensurePrebufferDisabled(nativeId);
        await this.ensureHomeKitTranscoding(nativeId);
    }

    private async ensurePrebufferDisabled(nativeId: string): Promise<void> {
        const state = sdk.deviceManager.getDeviceState(nativeId);
        const mixins = settingStringArray((state as any).mixins);
        if (!mixins.length)
            return;

        const nextMixins: string[] = [];
        let removed = false;
        for (const mixinId of mixins) {
            const mixinDevice = sdk.systemManager.getDeviceById(mixinId) as any;
            if (stateValue(mixinDevice?.pluginId) === PREBUFFER_MIXIN_PLUGIN_ID) {
                removed = true;
                continue;
            }
            nextMixins.push(mixinId);
        }
        if (!removed)
            return;

        const deviceId = stateValue((state as any).id);
        const device = sdk.systemManager.getDeviceById(deviceId) as any;
        if (!device?.setMixins)
            throw new Error(`Scrypted device ${nativeId} does not support mixin updates`);
        await device.setMixins(nextMixins);
        this.console.warn(`disabled Scrypted Rebroadcast/Prebuffer for ${this.deviceName(nativeId)}`);
    }

    private async ensureHomeKitTranscoding(nativeId: string): Promise<void> {
        const state = sdk.deviceManager.getDeviceState(nativeId);
        const interfaces = settingStringArray((state as any).interfaces);
        if (!state.id || !interfaces.includes(HOMEKIT_MIXIN_INTERFACE))
            return;

        const device = sdk.systemManager.getDeviceById(stateValue(state.id)) as any;
        if (!device?.getSettings || !device?.putSetting)
            return;

        const settings = await device.getSettings();
        const debugMode = settings.find((setting: Setting) => setting.key === HOMEKIT_DEBUG_MODE_KEY);
        if (!debugMode)
            return;

        const current = settingStringArray(debugMode.value);
        if (REQUIRED_HOMEKIT_DEBUG_MODE.every(item => current.includes(item)))
            return;

        const next = Array.from(new Set([...REQUIRED_HOMEKIT_DEBUG_MODE, ...current]));
        await device.putSetting(HOMEKIT_DEBUG_MODE_KEY, next);
        this.console.log(`enabled HomeKit video/audio transcoding for ${this.deviceName(nativeId)}`);
    }

    deviceName(nativeId: string): string {
        return this.deviceNames.get(nativeId)
            || (nativeId === NATIVE_ID ? this.getSetting('deviceName') : '')
            || 'ABB Door';
    }

    async targetData(nativeId = NATIVE_ID): Promise<Record<string, string>> {
        const config = await this.getResolvedConfigForNativeId(nativeId);
        const data: Record<string, string> = {};
        const entityId = config.cameraEntityId;
        const stationId = config.stationId;
        if (entityId)
            data.entity_id = entityId;
        if (stationId)
            data.station_id = stationId;
        return data;
    }

    async callHa(path: string, init?: RequestInit): Promise<any> {
        const response = await this.fetchHa(path, init);
        const text = await response.text();
        if (!response.ok) {
            const detail = text ? `: ${text.slice(0, 300)}` : '';
            throw new Error(`Home Assistant ${response.status} ${response.statusText}${detail}`);
        }
        if (!text)
            return undefined;
        try {
            return JSON.parse(text);
        }
        catch {
            return text;
        }
    }

    async fetchHa(path: string, init?: RequestInit): Promise<Response> {
        const token = this.getSetting('haToken');
        if (!token)
            throw new Error('Home Assistant token is not configured');
        const baseUrl = this.getSetting('haBaseUrl');
        if (!baseUrl)
            throw new Error('Home Assistant URL is not configured');

        const url = path.startsWith('http://') || path.startsWith('https://')
            ? path
            : `${normalizeBaseUrl(baseUrl)}${path.startsWith('/') ? path : `/${path}`}`;
        return fetch(url, {
            ...init,
            headers: {
                Authorization: `Bearer ${token}`,
                ...(init?.headers || {}),
            },
        });
    }

    async callHaService(domain: string, service: string, data?: Record<string, any>): Promise<any> {
        return this.callHa(`/api/services/${domain}/${service}`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
            },
            body: JSON.stringify(data || {}),
        });
    }

    async ensureStreaming(nativeId = NATIVE_ID): Promise<void> {
        const config = await this.getResolvedConfigForNativeId(nativeId);
        if (config.stationId) {
            try {
                await this.callHaService('abb_welcome', 'arm_streaming', {
                    station_id: config.stationId,
                    duration: 180,
                });
                return;
            }
            catch (e) {
                this.console.warn(
                    'targeted HA streaming arm failed, falling back to switch.turn_on',
                    e,
                );
            }
        }

        const entityId = config.streamingSwitchEntityId;
        if (!entityId)
            throw new Error('ABB Welcome streaming switch was not found in Home Assistant');
        await this.callHaService('switch', 'turn_on', { entity_id: entityId });
    }

    appleHomeHubPresent(): boolean {
        return settingBoolean(this.getSetting('appleHomeHubPresent'));
    }

    blockAppleHomeHubPreviewSetting(): boolean {
        return settingBoolean(this.getSetting('blockAppleHomeHubPreview'));
    }

    blockAppleHomeHubPreview(): boolean {
        return this.appleHomeHubPresent() && this.blockAppleHomeHubPreviewSetting();
    }

    blockedHomeKitClientIds(): Set<string> {
        if (!this.blockAppleHomeHubPreview())
            return new Set();
        return new Set(
            settingList(this.getSetting('blockedHomeKitClientIds'))
                .map(normalizeHomeKitClientId)
                .filter(Boolean),
        );
    }

    async previewsRingWithoutAnswering(nativeId: string): Promise<boolean> {
        const config = await this.getResolvedConfigForNativeId(nativeId);
        // Read live: the option can change in HA without a discovery event.
        const state = await this.callHa(`/api/states/${encodeURIComponent(config.cameraEntityId)}`) as HaState;
        return state?.attributes?.preview_before_answer === true;
    }

    ringPreviewBlockMs(): number {
        return Math.max(0, Number(this.getSetting('ringPreviewBlockSeconds')) || DEFAULT_RING_PREVIEW_BLOCK_SECONDS) * 1000;
    }

    streamAutoArmSuppressed(): number {
        return Math.max(
            0,
            STREAM_AUTO_ARM_SUPPRESS_AFTER_START_MS - (Date.now() - this.startedAt),
        );
    }

    private restartPolling(): void {
        if (this.pollTimer)
            clearInterval(this.pollTimer);
        const interval = Math.max(250, Number(this.getSetting('pollIntervalMs')) || 750);
        this.pollTimer = setInterval(() => {
            this.pollRing().catch(e => this.warnPoll(e));
        }, interval);
        this.pollRing().catch(e => this.warnPoll(e));
    }

    private warnPoll(error: unknown): void {
        const now = Date.now();
        if (now - this.lastPollWarning < 30000)
            return;
        this.lastPollWarning = now;
        this.console.warn('ring polling failed', error);
    }

    private async pollRing(): Promise<void> {
        if (!this.getSetting('haBaseUrl') || !this.getSetting('haToken'))
            return;
        const entityId = (await this.getResolvedConfig()).ringSensorEntityId;
        if (!entityId)
            return;
        const state = await this.callHa(`/api/states/${encodeURIComponent(entityId)}`);
        const next = state?.state === 'on';
        this.deviceForNativeId(NATIVE_ID).updateRingState(next);
    }
}

class AbbStreamingSwitch extends ScryptedDeviceBase implements OnOff {
    constructor(private provider: AbbDoorbellProvider, nativeId: string) {
        super(nativeId);
    }

    private async entityId(): Promise<string> {
        const entityId = (await this.provider.getResolvedConfig()).streamingSwitchEntityId;
        if (!entityId)
            throw new Error('ABB Welcome streaming switch was not found in Home Assistant');
        return entityId;
    }

    async refreshState(): Promise<void> {
        const entityId = await this.entityId();
        const state = await this.provider.callHa(`/api/states/${encodeURIComponent(entityId)}`);
        this.on = state?.state === 'on';
    }

    async turnOn(): Promise<void> {
        const entityId = await this.entityId();
        await this.provider.callHaService('switch', 'turn_on', { entity_id: entityId });
        this.on = true;
    }

    async turnOff(): Promise<void> {
        const entityId = await this.entityId();
        await this.provider.callHaService('switch', 'turn_off', { entity_id: entityId });
        this.on = false;
    }
}

class AbbDoorLock extends ScryptedDeviceBase implements Lock {
    private relockTimer?: NodeJS.Timeout;

    constructor(private provider: AbbDoorbellProvider, nativeId: string) {
        super(nativeId);
    }

    // HomeKit needs a state before the first unlock; a door opener rests locked.
    reportInitialState(): void {
        if (!this.lockState)
            this.lockState = LockState.Locked;
    }

    private settle(state: LockState): void {
        this.lockState = state;
        clearTimeout(this.relockTimer);
        this.relockTimer = setTimeout(() => {
            this.lockState = LockState.Locked;
        }, LOCK_RELOCK_MS);
    }

    async lock(): Promise<void> {
        clearTimeout(this.relockTimer);
        this.lockState = LockState.Locked;
    }

    async unlock(): Promise<void> {
        try {
            const entityId = await this.provider.unlockButtonEntityId(this.nativeId!);
            await this.provider.callHaService('button', 'press', { entity_id: entityId });
        }
        catch (e) {
            // HomeKit never sees a rejected unlock; without a state change it
            // would show "Unlocking…" forever.
            this.settle(LockState.Jammed);
            throw e;
        }
        this.settle(LockState.Unlocked);
    }
}

class AbbDoorbell extends ScryptedDeviceBase implements VideoCamera, Camera, Intercom, BinarySensor, Settings, DeviceProvider {
    private intercom?: IntercomSession;
    private sessionCounter = 0;
    private ringClearTimer?: NodeJS.Timeout;
    private lastRingAt = 0;

    constructor(private provider: AbbDoorbellProvider, private doorNativeId: string) {
        super(doorNativeId);
    }

    async getSettings(): Promise<Setting[]> {
        return this.provider.getSettings();
    }

    async putSetting(key: string, value: SettingValue): Promise<void> {
        return this.provider.putSetting(key, value);
    }

    async getDevice(nativeId: string): Promise<AbbDoorLock> {
        return this.provider.lockForNativeId(nativeId);
    }

    async releaseDevice(_id: string, nativeId: string): Promise<void> {
        this.provider.releaseLock(nativeId);
    }

    updateRingState(state: boolean): void {
        let current: boolean | undefined;
        try {
            current = this.binaryState;
        }
        catch {
            current = undefined;
        }
        if (current === state)
            return;
        try {
            this.binaryState = state;
            this.onDeviceEvent(ScryptedInterface.BinarySensor, state).catch(e => this.console.warn('ring event failed', e));
        }
        catch (e) {
            this.console.warn('ring state update failed', e);
        }
    }

    triggerRing(durationMs: number): void {
        this.lastRingAt = Date.now();
        this.updateRingState(true);
        if (this.ringClearTimer)
            clearTimeout(this.ringClearTimer);
        this.ringClearTimer = setTimeout(() => {
            this.ringClearTimer = undefined;
            this.updateRingState(false);
        }, durationMs);
    }

    private streamOptions(): ResponseMediaStreamOptions {
        return {
            id: `main-${this.doorNativeId}`,
            name: this.provider.deviceName(this.doorNativeId),
            container: 'rtsp',
            tool: 'ffmpeg',
            source: 'local',
            destinations: ['local', 'remote'],
            video: {
                codec: 'h264',
                profile: 'baseline',
                width: 640,
                height: 480,
                fps: 15,
                keyframeInterval: 30,
            },
            audio: {
                codec: 'pcm_alaw',
                sampleRate: 8000,
            },
        };
    }

    async getVideoStreamOptions(): Promise<ResponseMediaStreamOptions[]> {
        return [this.streamOptions()];
    }

    async getVideoStream(_options?: RequestMediaStreamOptions): Promise<MediaObject> {
        const startedAt = Date.now();
        const deviceName = this.provider.deviceName(this.doorNativeId);
        const logStep = (step: string, extra = ''): void => {
            this.console.log(`${streamTimingPrefix(deviceName, startedAt, step)}${extra ? ` ${extra}` : ''}`);
        };
        const requestSummary = compactRequestMediaStreamOptions(_options);
        this.console.log(
            `${streamTimingPrefix(deviceName, startedAt, 'request')} options=${JSON.stringify(requestSummary)}`,
        );
        await this.rejectBlockedHomeKitRingPreview(_options);
        if (!isHomeKitStreamRequest(_options)) {
            this.console.warn(
                `${streamTimingPrefix(deviceName, startedAt, 'blocked')} non-HomeKit stream request`,
            );
            throw new Error('ABB Welcome refused a non-HomeKit stream request.');
        }
        // Discovery is event-driven: the HA integration fires
        // abb_welcome_discovery_changed (handled over the websocket) whenever
        // the LAN RTSP URL or door topology changes, which clears this cache.
        // So only pay for a full /api/states refresh when we don't already
        // hold a usable stream URL — that keeps doorbell pickup fast on the
        // common warm-cache path instead of dumping every HA entity each time.
        const cachedConfig = await this.provider.getResolvedConfigForNativeId(this.doorNativeId);
        const callState = await this.doorCallState(cachedConfig.cameraEntityId);
        if (callState.ringOnly) {
            logStep(
                'ring-only-feed',
                callState.callActive
                    ? 'door call active: live video, then the waiting-for-ring picture'
                    : 'no call: the waiting-for-ring picture until the door rings',
            );
            return this.ringOnlyFeedStream(cachedConfig.cameraEntityId, (_options as any)?.refresh === true);
        }
        if (isValidRtspUrl(cachedConfig.rtspUrl)) {
            logStep('refreshAutoConfig:skip-cached');
        }
        else {
            logStep('refreshAutoConfig:start');
            await this.provider.refreshAutoConfig();
            logStep('refreshAutoConfig:done');
        }
        if ((_options as any)?.refresh) {
            this.console.log(
                `${streamTimingPrefix(deviceName, startedAt, 'skip-arm')} refresh=true`,
            );
        }
        else if (this.provider.streamAutoArmSuppressed()) {
            this.console.log(
                `${streamTimingPrefix(deviceName, startedAt, 'skip-arm')} startupSuppressionMs=${this.provider.streamAutoArmSuppressed()}`,
            );
        }
        else {
            logStep('ensureStreaming:start');
            await this.provider.ensureStreaming(this.doorNativeId);
            logStep('ensureStreaming:done');
        }

        logStep('getRtspUrl:start');
        const rtspUrl = await this.getRtspUrl();
        logStep('getRtspUrl:done', `url=${redactMediaUrl(rtspUrl)}`);
        const ffmpegInput: FFmpegInput = {
            url: rtspUrl,
            inputArguments: [
                ...RTSP_FFMPEG_INPUT_OPTIONS,
                '-i',
                rtspUrl,
            ],
            h264EncoderArguments: [
                '-vcodec',
                'libx264',
                '-profile:v',
                'baseline',
                '-level',
                '3.1',
                '-pix_fmt',
                'yuv420p',
                '-preset',
                'veryfast',
                '-tune',
                'zerolatency',
                '-r',
                '15',
                '-g',
                '30',
            ],
            mediaStreamOptions: this.streamOptions(),
        };
        logStep('createFFmpegMediaObject:start', `inputArguments=${JSON.stringify(ffmpegInput.inputArguments)}`);
        const mediaObject = await sdk.mediaManager.createFFmpegMediaObject(ffmpegInput, {
            sourceId: this.id,
        });
        logStep('createFFmpegMediaObject:done');
        return mediaObject;
    }

    private async rejectBlockedHomeKitRingPreview(options?: RequestMediaStreamOptions): Promise<void> {
        const raw = options as any;
        if (!raw || raw.destinationType !== HOMEKIT_DESTINATION_TYPE)
            return;

        const clientId = normalizeHomeKitClientId(raw.destinationId);
        if (!clientId)
            return;

        const blockMs = this.provider.ringPreviewBlockMs();
        if (!blockMs)
            return;

        const ageMs = Date.now() - this.lastRingAt;
        if (ageMs < 0 || ageMs > blockMs)
            return;

        // Remote Home app viewing through a Home Hub can use the hub's
        // destinationId. Only block local HomeKit clients so remote pickup
        // remains possible.
        if (raw.destination !== 'local')
            return;

        if (!this.provider.blockedHomeKitClientIds().has(clientId))
            return;

        // HA then only previews the ringing call, so an automatic preview no
        // longer takes it away from the indoor stations.
        if (await this.provider.previewsRingWithoutAnswering(this.doorNativeId)) {
            this.console.log(
                `allowed HomeKit ring preview for ${this.provider.deviceName(this.doorNativeId)} from ${clientId}: ` +
                'HA previews a ringing call without answering',
            );
            return;
        }

        this.console.warn(
            `blocked HomeKit ring preview for ${this.provider.deviceName(this.doorNativeId)} from ${clientId} ` +
            `(destination=${raw.destination}, ringAgeMs=${ageMs})`,
        );
        throw new Error(`ABB Welcome HomeKit preview blocked for ${clientId}`);
    }

    private async getRtspUrl(): Promise<string> {
        const config = await this.provider.getResolvedConfigForNativeId(this.doorNativeId);
        if (config.rtspUrl)
            return config.rtspUrl;
        throw new Error('ABB Welcome RTSP URL is not available yet. Reload the HA integration or refresh Scrypted discovery.');
    }

    async getPictureOptions(): Promise<ResponsePictureOptions[]> {
        return [
            {
                id: `latest-${this.doorNativeId}`,
                name: `${this.provider.deviceName(this.doorNativeId)} Snapshot`,
                picture: {
                    width: 640,
                    height: 480,
                },
                canResize: false,
                staleDuration: 10 * 60 * 1000,
            },
        ];
    }

    async takePicture(_options?: RequestPictureOptions): Promise<MediaObject> {
        const config = await this.provider.getResolvedConfigForNativeId(this.doorNativeId);
        // The auto-discovered image may belong to another station; only use an explicit override.
        const imageEntityId = this.provider.getSetting('imageEntityId').trim();
        const image = (imageEntityId && await this.fetchHaEntityPicture(imageEntityId))
            || await this.fetchHaEntityPicture(config.cameraEntityId)
            || (await this.waitingForRing(config.cameraEntityId) ? WAITING_FOR_RING_JPEG : FALLBACK_JPEG);
        return sdk.mediaManager.createMediaObject(image, 'image/jpeg', {
            sourceId: this.id,
        });
    }

    /**
     * A ring-only station (HA's ring_only attribute) streams only while it
     * rings or during its call: its indoor station rejects a call that HA
     * starts, so between calls a stream request would only fail.
     */
    private async doorCallState(cameraEntityId: string): Promise<{ ringOnly: boolean; callActive: boolean }> {
        if (!cameraEntityId)
            return { ringOnly: false, callActive: false };
        try {
            const state = await this.provider.callHa(`/api/states/${encodeURIComponent(cameraEntityId)}`);
            const attributes = state?.attributes || {};
            return {
                ringOnly: attributes.ring_only === true,
                callActive: attributes.door_call_active === true,
            };
        }
        catch (e) {
            this.console.warn(`call state read failed for ${cameraEntityId}`, e);
            return { ringOnly: false, callActive: false };
        }
    }

    /** True for a ring-only station with no call now. */
    private async waitingForRing(cameraEntityId: string): Promise<boolean> {
        const { ringOnly, callActive } = await this.doorCallState(cameraEntityId);
        return ringOnly && !callActive;
    }

    /**
     * One stream for a ring-only station that shows the waiting-for-ring
     * picture between calls and the door during one (see RingOnlyFeed).
     */
    private async ringOnlyFeedStream(cameraEntityId: string, skipArm: boolean): Promise<MediaObject> {
        const feed = new RingOnlyFeed({
            ffmpegPath: await sdk.mediaManager.getFFmpegPath(),
            placeholderPath: await waitingForRingPicturePath(),
            callActive: async () => {
                const state = await this.provider.callHa(`/api/states/${encodeURIComponent(cameraEntityId)}`);
                const active = state?.attributes?.door_call_active;
                if (typeof active !== 'boolean')
                    throw new Error(`Expected a boolean door_call_active for ${cameraEntityId}`);
                return active;
            },
            liveInputArguments: async () => {
                if (!skipArm && !this.provider.streamAutoArmSuppressed()) {
                    try {
                        await this.provider.ensureStreaming(this.doorNativeId);
                    }
                    catch (e) {
                        this.console.warn('arming HA streaming failed', e);
                    }
                }
                const cached = await this.provider.getResolvedConfigForNativeId(this.doorNativeId);
                if (!isValidRtspUrl(cached.rtspUrl))
                    await this.provider.refreshAutoConfig();
                const rtspUrl = await this.getRtspUrl();
                return [...RTSP_FFMPEG_INPUT_OPTIONS, '-i', rtspUrl];
            },
            console: this.console,
        });
        const ffmpegInput: FFmpegInput = {
            inputArguments: await feed.open(),
            mediaStreamOptions: {
                ...this.streamOptions(),
                id: 'ring-only-feed',
                container: undefined,
            },
        };
        try {
            return await sdk.mediaManager.createFFmpegMediaObject(ffmpegInput, {
                sourceId: this.id,
            });
        }
        catch (e) {
            feed.close('creating the media object failed');
            throw e;
        }
    }

    private async fetchHaEntityPicture(entityId: string): Promise<Buffer | undefined> {
        if (!entityId)
            return undefined;
        try {
            const state = await this.provider.callHa(`/api/states/${encodeURIComponent(entityId)}`);
            const picture = state?.attributes?.entity_picture;
            if (!picture)
                return undefined;
            const response = await this.provider.fetchHa(picture);
            if (!response.ok)
                return undefined;
            const type = response.headers.get('content-type') || '';
            if (!type.includes('image/'))
                return undefined;
            return Buffer.from(await response.arrayBuffer());
        }
        catch (e) {
            this.console.warn(`snapshot fetch failed for ${entityId}`, e);
            return undefined;
        }
    }

    async startIntercom(media: MediaObject): Promise<void> {
        await this.stopIntercom();

        const talkbackSessionId = randomUUID();
        const session: IntercomSession = {
            id: ++this.sessionCounter,
            talkbackSessionId,
            talkbackStarted: false,
            process: undefined as any,
            targetData: {
                ...await this.provider.targetData(this.doorNativeId),
                talkback_session_id: talkbackSessionId,
            },
            buffer: Buffer.alloc(0),
            queue: [],
            sending: false,
            stopped: false,
            stderr: '',
            stats: newTalkbackStats(),
        };

        try {
            const inputArguments = await this.getIntercomFfmpegInputArguments(media, talkbackSessionId);

            const ffmpeg = await sdk.mediaManager.getFFmpegPath();
            session.process = spawn(ffmpeg, [
                '-hide_banner',
                '-loglevel',
                'warning',
                '-nostdin',
                // Hand each decoded microphone frame on at once.
                '-fflags',
                'nobuffer',
                '-flags',
                'low_delay',
                ...inputArguments,
                '-vn',
                '-ac',
                '1',
                '-ar',
                '8000',
                '-acodec',
                'pcm_s16le',
                '-flush_packets',
                '1',
                '-f',
                's16le',
                'pipe:1',
            ]);
        }
        catch (e) {
            throw e;
        }

        this.intercom = session;
        this.console.log(`started ABB HA intercom session ${session.talkbackSessionId}`);

        session.process.stdout.on('data', chunk => this.enqueuePcm(session, chunk));
        session.process.stderr.on('data', chunk => {
            session.stderr = (session.stderr + chunk.toString()).slice(-1000);
        });
        session.process.on('close', (code, signal) => {
            if (this.intercom === session)
                this.intercom = undefined;
            const detail = session.stderr ? ` ${session.stderr}` : '';
            if (!session.stopped || code)
                this.console.warn(`intercom ffmpeg exited code=${code} signal=${signal || ''}${detail}`);
            if (session.talkbackStarted) {
                this.provider.callHaService('abb_welcome', 'talk_stop', session.targetData)
                    .catch(e => this.console.warn('HA talk_stop after ffmpeg close failed', e));
            }
        });
    }

    private async getIntercomFfmpegInputArguments(media: MediaObject, talkbackSessionId: string): Promise<string[]> {
        this.console.log(
            `intercom media for ABB HA session ${talkbackSessionId}: ${JSON.stringify({
                mimeType: media?.mimeType,
                sourceId: media?.sourceId,
                toMimeTypes: media?.toMimeTypes,
            })}`,
        );

        let lastError: unknown;
        try {
            const ffmpegInput = await sdk.mediaManager.convertMediaObjectToJSON<FFmpegInput>(media, ScryptedMimeTypes.FFmpegInput);
            const inputArguments = ffmpegInput.inputArguments?.length
                ? [...ffmpegInput.inputArguments]
                : ffmpegInput.url
                    ? ['-i', ffmpegInput.url]
                    : [];
            if (inputArguments.length) {
                this.console.log(
                    `using FFmpegInput mic source for ABB HA intercom session ${talkbackSessionId}: ${JSON.stringify({
                        hasUrl: !!ffmpegInput.url,
                        inputArgumentCount: inputArguments.length,
                        container: ffmpegInput.container,
                    })}`,
                );
                return inputArguments;
            }
        }
        catch (e) {
            lastError = e;
            this.console.warn('FFmpegInput mic conversion failed; trying local mic URL', e);
        }

        try {
            if (media?.convert) {
                const ffmpegInput = await media.convert<FFmpegInput>(ScryptedMimeTypes.FFmpegInput);
                const inputArguments = ffmpegInput.inputArguments?.length
                    ? [...ffmpegInput.inputArguments]
                    : ffmpegInput.url
                        ? ['-i', ffmpegInput.url]
                        : [];
                if (inputArguments.length) {
                    this.console.log(
                        `using MediaObject.convert FFmpegInput mic source for ABB HA intercom session ${talkbackSessionId}: ${JSON.stringify({
                            hasUrl: !!ffmpegInput.url,
                            inputArgumentCount: inputArguments.length,
                            container: ffmpegInput.container,
                        })}`,
                    );
                    return inputArguments;
                }
            }
        }
        catch (e) {
            lastError = e;
            this.console.warn('MediaObject FFmpegInput mic conversion failed; trying local mic URL', e);
        }

        const fallbackMimeType = media?.mimeType || 'audio/basic';

        try {
            const inputUrl = await sdk.mediaManager.convertMediaObjectToInsecureLocalUrl(media, fallbackMimeType);
            this.console.log(`using insecure local mic URL for ABB HA intercom session ${talkbackSessionId}: ${redactMediaUrl(inputUrl)}`);
            return ['-i', inputUrl];
        }
        catch (e) {
            lastError = e;
            this.console.warn('insecure local mic URL conversion failed; trying secure local URL', e);
        }

        try {
            const inputUrl = await sdk.mediaManager.convertMediaObjectToLocalUrl(media, fallbackMimeType);
            this.console.log(`using secure local mic URL for ABB HA intercom session ${talkbackSessionId}: ${redactMediaUrl(inputUrl)}`);
            return ['-i', inputUrl];
        }
        catch (e) {
            throw lastError || e;
        }
    }

    async stopIntercom(): Promise<void> {
        const session = this.intercom;
        if (!session)
            return;
        this.intercom = undefined;
        session.stopped = true;
        session.process.kill('SIGTERM');
        if (session.talkbackStarted) {
            session.talkbackStarted = false;
            await this.provider.callHaService('abb_welcome', 'talk_stop', session.targetData)
                .catch(e => this.console.warn('HA talk_stop failed', e));
        }
    }

    private async startHaTalkbackWithRetry(
        targetData: Record<string, string>,
        shouldContinue: () => boolean = () => true,
    ): Promise<boolean> {
        const deadline = Date.now() + 8000;
        let lastError: unknown;
        do {
            if (!shouldContinue())
                return false;
            try {
                await this.provider.callHaService('abb_welcome', 'talk_start', targetData);
                return true;
            }
            catch (e) {
                lastError = e;
                if (!shouldContinue())
                    return false;
                await sleep(TALK_START_RETRY_MS);
            }
        } while (Date.now() < deadline);
        throw lastError;
    }

    private enqueuePcm(session: IntercomSession, chunk: Buffer): void {
        if (session.stopped || this.intercom !== session)
            return;

        const chunkMs = Math.max(40, Math.min(250, Number(this.provider.getSetting('talkChunkMs')) || 100));
        const bytesPerChunk = Math.max(320, Math.round(8000 * 2 * chunkMs / 1000));
        session.stats.pcmBytes += chunk.length;
        session.buffer = Buffer.concat([session.buffer, chunk]);
        while (session.buffer.length >= bytesPerChunk) {
            session.queue.push(session.buffer.subarray(0, bytesPerChunk));
            session.buffer = session.buffer.subarray(bytesPerChunk);
        }

        const maxQueued = Math.max(1, Math.ceil(TALK_MAX_QUEUED_MS / chunkMs));
        while (session.queue.length > maxQueued) {
            session.queue.shift();
            session.stats.droppedChunks++;
        }

        this.pumpPcm(session).catch(e => this.console.warn('talkback PCM pump failed', e));
    }

    private async pumpPcm(session: IntercomSession): Promise<void> {
        if (session.sending)
            return;
        session.sending = true;
        try {
            if (!session.talkbackStarted && session.queue.length && !session.stopped && this.intercom === session) {
                const started = await this.startHaTalkbackWithRetry(
                    session.targetData,
                    () => !session.stopped && this.intercom === session,
                );
                if (!started)
                    return;
                if (session.stopped || this.intercom !== session) {
                    await this.provider.callHaService('abb_welcome', 'talk_stop', session.targetData)
                        .catch(e => this.console.warn('HA talk_stop failed', e));
                    return;
                }
                session.talkbackStarted = true;
                // Speech captured while the call was being answered is already
                // late; the door hears live speech instead of that backlog.
                session.queue.length = 0;
                this.console.log(`ABB HA intercom session ${session.talkbackSessionId} started after first PCM`);
            }
            while (!session.stopped && this.intercom === session && session.queue.length) {
                // One call carries everything queued, so a slow HA round trip
                // cannot let a backlog build up behind it.
                const pcm = Buffer.concat(session.queue.splice(0));
                const sentAt = Date.now();
                await this.provider.callHaService('abb_welcome', 'talk_pcm16le', {
                    ...session.targetData,
                    pcm16le: pcm.toString('base64'),
                });
                this.recordTalkbackCall(session, Date.now() - sentAt);
            }
        }
        finally {
            session.sending = false;
        }
    }

    private recordTalkbackCall(session: IntercomSession, rttMs: number): void {
        const stats = session.stats;
        stats.calls++;
        stats.rttTotalMs += rttMs;
        stats.rttMaxMs = Math.max(stats.rttMaxMs, rttMs);
        const elapsed = Date.now() - stats.windowStartedAt;
        if (elapsed < TALK_STATS_INTERVAL_MS)
            return;
        this.console.log(
            `talkback ${session.talkbackSessionId}: received ${(stats.pcmBytes / 16000).toFixed(2)} s of speech in ${(elapsed / 1000).toFixed(2)} s, `
            + `dropped ${stats.droppedChunks} late chunks, ${stats.calls} HA calls rtt avg ${Math.round(stats.rttTotalMs / stats.calls)} ms max ${stats.rttMaxMs} ms`,
        );
        session.stats = newTalkbackStats();
    }
}

// 640x480 "Waiting for a ring" picture shown by a ring-only station between
// rings, when its indoor station cannot be called and sends no video.
const WAITING_FOR_RING_JPEG = Buffer.from([
    '/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAoHBwgHBgoICAgLCgoLDhgQDg0NDh0VFhEYIx8lJCIfIiEmKzcvJik0KSEiMEExNDk7',
    'Pj4+JS5ESUM8SDc9Pjv/2wBDAQoLCw4NDhwQEBw7KCIoOzs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7',
    'Ozs7Ozs7Ozv/wAARCAHgAoADASIAAhEBAxEB/8QAHAABAQADAQEBAQAAAAAAAAAAAAEEBQYHAwII/8QATRAAAgICAQIEBAIHBAQK',
    'CQUAAAECEQMEBQYhEhMxQQdRYYEUcSIyNnORobEVFiOyJjXR4TM0QlRlcnSSk6MXJDdSZIKiwfBDRGJ1w//EABkBAQEAAwEAAAAA',
    'AAAAAAAAAAABAgQFA//EACURAQACAgEEAQUBAQAAAAAAAAABEQIDBCExQVETEhQiIzJhgf/aAAwDAQACEQMRAD8A8uABmxAAAAAA',
    'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA',
    'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA',
    'AAAABaFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFA',
    'AKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA',
    'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAoUUAShRQBKFFAEoUUAShRQBKFFAE',
    'oUUAShRQBKFFAEoUUAShRQBKFFAEoUUAShRQBKFFAEoUUAShRQBKFFAEoUUAShRQBKFFAEoUUAShRQBKFFAEoUUAShRQBKFFAEoU',
    'UAShRQBKFFAEoUUAShRQBKFFAEoUUAShRQBKFFAEoUUAShRQBKFFAEoUUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA',
    'AAAAAAADL1eK395KWvqznFptTaqLp06bpPv7WBiA6PD0bsS8X4jbxwqq8EXO/nd1Xt8z6/3L/wCkP/J/3lqS4cuDqP7l/wDSH/k/',
    '7z55ujcygng3IZJX3U4OCr803/QVJcObBn7fCcjpW8utNwVvxw/SVL1br0Xv3owCAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA',
    'AAAAAAAAAAAAACgCAoAgKAICgCAoAgKAICgCAoAgKAICgCAoAgKAICgCAoAgKAICgCAoAh+8GDLs544MMHkyTdJL3/8Az5n5Ox4b',
    'Qx8JxmTf23WSeNSkmknBeqirp23Vr50va3YiyZp8uO4DU43W/G8o4SlGLcoTpwgn6Jr3ft8rfZN0z573V6jPwaGBSSfeeVOn6+iT',
    'T+Ttv7Gk5Pldnk87lkk44ruGFN+GNXX5vu+/19l2MIWle2fm57lc8FGe7kSTu4JQf8Uk/sfH+0+R/wCfbP8A40v9pjAWtMn+0+R/',
    '59s/+NL/AGn1w85ymv4vBu5HdX42p+nyu6+xggWU6PR6vyxajvYFkikl48SqXZPu03Tt16VXf8jO2+J47ntd7ejkhDK7SnFUpSu/',
    '01V39fXvffsccZGlyGzx2dZdfI4u03G34ZV7Ne/q/wAr7UL9pXp+NrU2NHO8OzjePIknTp2n7prs/sfE7bYw4ep+GhlxtY8qbcbp',
    '+CS7OLa70+z9vZ17HFyjLHNwmnGUW001TTXqmhMUsTb8goIICgCAoAgKAICgCAoAgKAICgCAoAgKAICgCAoAgKAICgCAoAgKAICg',
    'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA2/TOitvlY5JpvHrrzH2dN32Vr079/rTPt1VyH4ndWpjlePB+tT7Ob9',
    'fR06Xb5p2bPpTDHX4rLt5EsayTbc2+zhFVb70qfi/wDyjkcuSebLPLkdzyNyk6q23bfYs9ITvL8gAih+8WHLml4ccHJr1r0X5v2P',
    'zCDyZIwVJyaSv07nRYsccWKOOCpRVIsRZM00GbWzYK8zG4p+j9V/FHzOlaTTi0mmqafozntnD5GxPHdpPs/o+6/kJiiJt8wAQbPp',
    '/kP7P5OPjlWHN+hkt0lfo/VLs/d+ibM7q7RWLax7kU6zLwzdOk0lTv6r2+j+pzx2XJRfJdKRzNrNljjhlbTSppLxPt27Lxdv/uWO',
    'sUk9JcaACKAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABQoABQoABQoABQoABQoABQoABQoABQoABQoABQoABQoABQo',
    'ABQoABQoABQoABQoABQoDseP/Yuf7jN/WRxx2PHfsZP9xm/rI46iz4SAChRFWMnCalF0000/k0b/AAbENjEpQauk2k7afyZz9FjJ',
    'wkpQbi16NOmixNExbosmSGKDlkkope7Zz+fLLNmlkl2cndfJey/gSc55H4pylJpVbbbPzQmbIigChRAOx4/9i5/uM39ZHHUdjx37',
    'GT/cZv6yLCS44ChRFAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAKFAAAAAAAAAAAAAAAAAAAA',
    'AAAAAAAAAAAAAAAAAAAAAAAAAAHY8d+xk/3Gb+sjjjseO/Yyf7jN/WRxxZ8JAACKAAAAAAAAHY8d+xk/3Gb+sjjjseO/Yyf7jN/W',
    'RYSXHAAigAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAtCgIC0KAgLQoCAtCgIC0KAgLQoCAtCgIC0KAgLQoCAtCgIC0',
    'KAgLQoCAtCgIC0KAgLQoCAtCgIC0KA7Djv2Mn+4zf1kccdlx37GS/cZf6yOOos+EhAWjacB0/t9Qb619deDHGnmzNWsa+f1b70vf',
    '6JNrDPOMInLKaiGURMzUd2qN1q9HdQ7eJ5MfF5opOmsrWJ3SfpJptd/Wq/gek8dxfDdHcYsmXJhxySaybWVJTyNq2l7127RV+nu7',
    'b0+98TdHDl8Ojo5tpJtOc5rEmk+zXZtp9/VJrt2+XNnmbtkzGjG49y2/gwxi85r/AByOx0X1HrYZZcnGZHGNWsc4Tfd12UW2/X2R',
    'pMmOeHLLHkhLHkg3GUZJppp000/Rpnour8UdWeVrb4zNhx1aeLKsjbtdqaj2q+9/Y6DJHgeseOlCOTDtxSaU4qsuFt+qtXFtx91T',
    'r0aJ93v1z+7Co9wfDhn/ABl1eMA3vUvSu305mi5y/EauSlDYUaV13i1bp+td+67r0aWjo6WGzHZjGWM3EtXLGcZqY6odjx37GT/c',
    'Zv6yOPo7Hjv2Ml+4y/1kekMJcaC0KIqAtCgIC0KAgLQoCAtCgIC0KAgLQoCAtCgIC0KAgLQoCAtCgIC0KAgLQoCAtCgIC0KAgLQo',
    'CAtCgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAADseO/YyX7jL/WRxx2PHfsZL9xl/rI44s+EgPYuL47R6O6dyZci',
    'ipY8aybORNN5Jpeibq1bqK7evzbb836O1obfVnH4skpJLI8icWk7gnNfa0r+lnYfE7enh4zU0Y+JLZyOc2pNJqCXZr3Tck/o4r7c',
    'rmTOzbjoiek927orHCc5/wCOF5rmtvm9/Js7OXI4ObeLE52sSdUkuy9Ek2krq33MzhekOX53D+I18ePFru0s2aTSk00mkkm36vvV',
    'dmrtUOkOFxc7z0NfY76+ODy5YqTTkk0kk0vdtX6drpp0eyE5XL+2rXriLNWr5byyl5Dy3Q3NcTqS2pxw7GKCcsj15NvGlXdppNrv',
    'fZOkm3SNLo7+3xuytjS2MmDKq/Sg6tWnTXo1aVp2nXc94PK/iFwmPjeXhuYO2Pe8c5Rcm2siacmu3ZO0/V979FSJxObO+fj2RFyu',
    '7RGuPqxl3OCfG9a9Nxlmxf4eW1KHiTnhyLtaa9GvVNrumrVNo8g3Naeju59TI4vJgySxycW2m02nV12tHa/DDemt3d45+J4541mV',
    'ydRaaTpfNqSt/wD8V6+2u+I2tDX6o82EpN7OCGSabVJq4dvpUF97Lxr08jLT47wm389cZ+fLlTseO/YyX7jL/WRxx2PHfsZL9xl/',
    'rI60NKXHAAigAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAUKAAUKAAUKAAUKAAUKAAUKAAUKAAUKAAUKAAUKAAUKAAU',
    'KAAUKAAUKAAUKAAUKAAUKA7Hjv2Ml+4y/wBZHHHY8f8AsZL9xl/rI46iz4SG86Lz4tfq7j8maXhi5ygnTfeUHFLt820vudX8Udac',
    '9LQ204+XiyTxyTbtuSTVfSoO/wA0ed48mTDljlxzlDJBqUZRbTTTtNNejTPY45NLrHpecYTiobWPwzSbbw5FTp+jbTp+1pL2ZyeX',
    'evfhu8R0lu6fzwyw8vO+huV1+J6ijPalGGLPjeF5JOljbaab7elpL2Su26R68eEcho5+N38+lsKsuCbi+zSdejVpOmqadd00zpOF',
    '+IPJcbh8jcx/2hjVuMsmRrIm2nTk07S79mr7+tJInN4k75jZr70ujdGu8cnqZ5j8SOV193k9fRwSjkemprJOLtKcmrj6eqUVdN92',
    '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',
    'x1R1nwnTE5cK9PI5ywtuGvjioY000k7a/OkvQ8Po9m671Ojsi5HNyEsK5lakniTzTUvEoPwVFOn3r27+5zfRPw1jzWjj5Tl8mTFr',
    'ZO+HDjaUsi+bbuk/ZLu/W12sPPaFHs2Po74ebew+P18mCW0rXhx7zc7XrS8TTa+VHEdcdC5Olp49rWyz2NDNLwqU0vFjlVpOuztJ',
    '01Xo+3zDkKFHsHS3QnTnJ9I6W7s8b5m1mwtufn5FbtpOlJJei9jXcp0Z0rwnTG3izbeHY5rDruffZqSnV9oJrt8rTA8woUDoOjeF',
    '43m+YyYOW23q6mHA80prIoejikm32S7gc/Qo9a1OD+F+1sQ0MGfHm2MjUYN7GVOTfok7UW2cx190Pj6Wnh2tLJPJpbEnBKbTljnV',
    '02vVNXXv2d/MDjKFA6XoHidHm+qcWjyODzteWOcnDxuNtK13TT/mBzVG/wCieU4zhupcO5yuHzNdRaT8Hi8uT9JV713+ve16HpHJ',
    'fDXpjFu4drIo6HHYIN5k9iSWSTaq5TbpJX6Vdo5/D0101tfEnDxmphx7HGZNR5PDj2ZTTkk+6kpX7LtYGt+JPUXCc/t6kuIj454l',
    'JZdjy3Dxp1S7pN1T9V79jiqO5+JvTnE9PbHHR4rU/DrPCbyLzJztpxr9ZuvV+h13/o34Db6ahPU4+OPezasXDNLPkaU3FO2vFVW7',
    'qgPGKFHsnDdBdD7OKepj2IcntYlWWcNp+JP0b8MGklfzv82cD110rHpbmY4dfJOersQ8zC592qdOLfvXbv8AJoDmaFHqvSvwv0Hx',
    'ePkOoHOeTLBZFgU3COOLVrxNU7ru+6S9DM1+g+iuV5PFk4rZxZ8WBv8AE6uLac1JNNJ2n4k06d3TpoDx6hR6B8TemOG6ewcdLitP',
    '8O88siyPzJztJRr9ZuvV+h5+AoUAAoUAAoUAAoUAAoUAAoUAAoUAAoUAAoUAAAAAAAAAAAAAAAAAAAAAAAAAAOl+HvIf2d1roScq',
    'hnk8Evr41S/nX8Dmj6Yc09fPjz45VkxyU4v5NO0/4oD+hN/hY7fVvFco4r/1PDnTbXq34VFfzkzzH4lc1k/v5jlgl34xY1Cn28af',
    'jb/i0vsd7i+JnSc8UJZOTeObinKD18r8LrurUadHinL70uT5fb35XexmnkSfsm20vsqQHvHN8dh6i0OK2ILxY8e3g2o9vWF91+TT',
    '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',
    '+i9LfzNDQotlInTtdmdZs58a4+XUKkvP2dZa6XusruM5fT9FX9zlKFEG4439l+a/PB/nZlbejm5vi+Oz8eo5nr4FhzYlJJ42m+7T',
    'fo79TnaFAdLvJcbxHBuc45Xg2JzyeBpq1JNpP0denyuzO3lyObent8fx/GbWtkl48ew8UG0n3/Sbaaa97OMoUWynQ6W2+Qz8vqbO',
    'fDj2N5JQyJ1Bzi7pP5P2Z+uJ4/Z4HblyPJRjr48OOajFzTeWTTSSSbv1u/Tsc5QoWIdTxWvyOXV1sO7p4NvjJU1kyTinhi+7alaa',
    'a+T+VHL0KIOg4nDiyZ+Z0NLIsnm4pQ17aTmlLtTfu0fvitHYw6G3HV18M+WxZlFwyKMnCFd3FPtd9mc5QoFOm52Wy+nNL8Znjmzr',
    'Zmp+FpqDr9Xt27Krr37GD1c2+p9y3dOC/wDoRp6FCx0PO6extZtTkNanr5MOKEcymklOkqfe00/4GVs62zn0NqfUGrhxZMeFvDtq',
    'UVPJNekXTqV/kcpQotlIdTlzQfT8eY8S896v4GvfxXTf5+C/4nL0KIOo3c0VwEuVTXnb+DHrN+9xbU2/zUI/xMDlH/o1wi9qz/50',
    'aahQG/2M0dfh+nM803HHkyza+aWROv5G03lyObent8fx/GbWtkl48ew8UG0n3/Sbaaa97OMoUWynQ8bsZdne53PmlB5JaOXxPH+q',
    '2mla+nYx+nf1eWX/AEdl/qjTUKIIdTxWvyOXV1sO7p4NvjJU1kyTinhi+7alaaa+T+VHL0KA6HXxa+5xvIcRpZ4PJHb87X8ckvOg',
    'k1Sb7XVMmrqZeC4/kMnIKOHJs67wYsLknKTbVuk+yVerOfoUBueUf+jXCL2rP/nQ5xt8bwyb/wD2r/zM01CgOpy7eLR5vgNnO6xw',
    '0MSk/kmpK/td/Y+048xrbUs+Dj+KWKLcobaxwUa9nd2u33OQoULKb3Qf9rcNt8fHJCG3PZWxCEmorL2aaTfa160fvV1MvBcfyGTk',
    'FHDk2dd4MWFyTlJtq3SfZKvVnP0KA3PKP/RrhF7Vn/zo+2xmWvw/TmxNNxx5MsmvmllTr+RoKFAdnvLkc29Pb4/j+M2tbJLx49h4',
    'oNpPv+k200172cpyOxl2uQz5s8oSySm/E8f6ra7Wvp2MehQG541tdL81Tq3gT/77Jxv7L81+eD/OzT0KA3PKP/RrhF7Vn/zo+2fM',
    'tfiOnM803HHkyya+aWVOv5GgoUgOg5fhNnb5PPvYcmKelnm8i2XkShFPu772mvSqvsZHKx3n1jkfFzXnwxQcbaXiXgSap9nafoa+',
    'GnwEcqyz5XLPCnbw/h2ptfK7r7mFyu++T5PPuOPgWRqo/JJJJfwSKNtzOnCWjgybGpg0uSyZ/A8WKSSnBr9dpNqPfsaXe08nH7uX',
    'UzSg8mN03B2n2vs/ufChRBAWhQEBaFAQFoUBAWhQEBaFAQFoUBAWhQAAAAAAAAAAAAAAAAAA2nTOHHn6h1MWbFDJjk3cJpNP9F+q',
    'YGrB02jsa/LvbwbfF6eHBjxTl+IwYfLeNr0trs/y9zQaejs7+bydXDLLOraXsvm36JfVgfAGZt8VvaM8cNnA4PK6g7TTf0abX8zZ',
    '8l01n1tDUy4sMVJ4287eaHaV0q791VegGgBky47bjyP9nvC1teNQ8Fr1f1uvvdFx8dt5d+WjDC3sRck4NpU1bdtuu1PvYGKDN0uI',
    '3+QhLJq67yQi6c21FX8rbSb+hj7OrsamxLX2MU8eWLpwa7gfIGxydP8ALY9Z7E9Kagl4mrXiS+bjdpfYx9XjtvdxZMutglljjcVL',
    'wtWnJ0lXq7a9gMYGbu8Pv8fijl2tdwxzdKaakr+Vpun9GYQAGwjwXKSxvLHUk4LCs7l4lSg02nd+tJ9vX6Db1tvNs6WCWnhw5M2G',
    'CwxxJLzE3Sk3dW/duvsBrwbKPTvLzhOUdKbWNtNJq3Tp0rtq0+6swtfWz7eeODBinkyydKMVbYHyBssnTvLYvE56jSjBzbU4tJJW',
    '+6dXXt6/Q+OlxO/yMJT1ddzhF05tqKv5W2lf0AwwfTY18upnnr54PHkxupRfs/sbfhuCychobew8Sk1jawPzUv07V2m1Xb59gNID',
    'oNDS2I8JzWn5TlnWTBHwQak2/G+yatM1m7w/Icfijl2tdwxzdKaakr+Vpun9GBhAzdLiN/kISyauu8kIunNtRV/K20m/oY+zrZ9P',
    'PLBs45YskfWMlTQHyB+seOeXJHHji5zk0lFK22/ZI6PgeE5LR57Tz7OrKGNTabUk/DcXVpNtfcDmgZOHS2d/blh1cM8uS22or0V+',
    'rfol9WfTd4fkOPxLJs6zhjbpTTUlfytNpMDCBmaXE7/IQlk1tdzhF05tqMU/lbaVnz3NDb4/MsO3glim1aT9GvmmuzX5AY4Nhn4L',
    'k9bFny5tWUMeu0sknJNJuqrv39V6X6mDDHPJOOPHFzlJpJJW236JID8gz9rhOR0dd7GzrOGNNJvxptN+iaTtfcanBcnvYFn19SUs',
    'bdKTaj4n9Lav7AYAMjBx+1s7v4HHhb2La8ttRaaTbu6rsmZD4LlFqPaepNYkvE3atL1tq7SrvdAa8H309Ha5DN5OphllnVtL0S+b',
    'b7JfmbvW47b4/hOYjt4Xjc8WJxdpp/p96abTA50GfqcHyW9hWbX1XLG20pOSipP6W1f2MKcJY5yhKLUotpp+zXqgPyDL1uK3tvBH',
    'Pr67yY5ZHjTTX6yVtNXaVd7fb6k3uM3eNlBbeB4/MVxdppr6NNpgYoM/U4Pkt7Cs2vqt426UpSUE39Lav7GLs62fUzywbOKWLJH1',
    'jJUwPkD74NPPtY82TDj8ccEPHkppNL503b+w1tTY2/N8jH4lhxvJkbaSUV6u2/r6eoHwBm7UM647Slk1cOPFJT8vLBJSy06fiadu',
    'n2VpH0hwHK5dZbEdObxteJW0m180m7f2QGuBu+qMc8vUUseOLnOUMSUUrbfgXZIxNrguT08Dz7GpKONV4mmn4b+aTbX3A14MrS43',
    'c5CUo6mCWTwq5NUkvzbpL+I3eM3eOcfxeCWNT/Vdpp/k02n/ABAxQAAAAAAAAAAAAAAAAAABaFAQFoUBAWhQEBaFAQFoUBAWhQEN',
    'v0p+0ul/1pf5Wamj66m1n0dmGzrZPLy423GVJ1ar0dr0YHRcTyvIczyi47fa3NTI35kZ41+gkn+kmkmmvmfnjI6ePpzklL8ROC2U',
    'sj12lN467Ntp9rs1mx1Fy+1glgybj8uaqShCMLXybSTMTS3tvj8zy6meWKbVNrumvk0+z+4spstnf4/+wsmjp4NxxeZZFPO4tQdN',
    'NKkqtWTmv9VcM/b8M1f18TMLd5Xe5CMY7Ww5xi7UUlFJ/Okkr+ohyu9j0Hox2H+Hd/oNJ1frTatfZgdBmdqPUd93o14vfz/+D/l6',
    '/Ym01jxbvOqk9zThCFeinP8ARnX1Xgk/uc497aegtB5X+GWTzFCl61V3V/a6E9/ayaGPRlmb18UnKEKVJu7d1fu/4iynQb741cHx',
    'K2YbrwvDaevKKh47/Su0+9jW3tLe6h4aKxZo48MVBS2Gm51fgdrs6fY0ulzHIcfili1tlwxt24OKkr+dNNI+G1ubO7sefsZp5MtJ',
    'KTdUl6JV6fYtlN/De43R56Ww8PKS3Y5H4oynB+Ju000lbX0Phx+dw4DnsuveNSliSS7NRc2q/g6MOXUfLyxeU96bVeG/CvFX/Wq/',
    '5mHi29jDq59XHkrFncXkjSd07XerVN+wsps+OlKXSnLwk24454JRT9m5NNr7JGlPvi29jDq59XHkrFseHzI0nfhdrvVqm/Y+NEG7',
    '6lzZHi4vB4n5cdDFJR9raab/AIJGVs/6/wCnf+z6v9TQbO3sbbxPYyeN4saxQ7JVFei7Lv8Am+5+5cjtz2NfYllvJrRhDC/Cv0VF',
    '2lVU6+tixs47OaXXKyPI3L8d4Lv/AJPjqvyrsZWrFwz9Sfhk1sR8SxqPqoeN+KvtRz62863VurJ/jrJ5vjpfrXd1VevtVGXxr5Lb',
    '5PJsaWdR3HeRvxqDm2+6V0m3d18rAzellnrk3DxeR+CyeP5XXb7+v8zH1N7TzcZi43kseaGOGRzw58Pdpvs7T9Vfy7m1ebk9LU29',
    'nms6hKevPDg17inKU6Tl4Y9uy92aPV5vktLXWDX2XDGm2k4RdN93TabX2KPnyujk4zksupkyrI8bVTXumk129uzXYzeDV8dzCXd/',
    'hbr6KSNTly5M+WWXNklPJN25Sdtv6s+ulvbXH5/P1MzxZGnFtJNNP1TT7NfmQbTicuTD01zUscnGT8mNp96cmmvum0fnjpOXSnLw',
    'bbjCeCUU/ZuTTa+yRr58lt5IbMJZbjtOLzLwpeJp2vbtX0o/GLb2MOrn1ceSsWx4fMjSd+F2u9Wqb9gOh33xq4PiVsw3XheG09eU',
    'VDx3+ldp97NXze9r7q01gxZ4LDh8tTztOU0m6dr1ruj46XMchx+KWLW2XDG3bg4qSv5000j4be3sb2d59nLLLkaSt+yXokvRL6ID',
    'Z9KJvlcrgk88dbI8Hz8ddq+tWfvpFbL6lxOLn/ynmbv0p3f3r196NLiy5MGWOXDklDJB3GUXTT+hsZdR8vLLDK91+LG/EmoRSbqr',
    'aSp+vvYGVr+P+63IvWvzfxMfO8Pr5VOr+l2fngnJcVy/m3+F/Dd79PMteD73Zq9Xe2tHO8+tnniyO02vdfJr0a+jPru8tv8AIQjj',
    '2dhzxxdqCSjG/nSSV/UDP5vxrh+I8m/wn4f29PNt+K/r/vG05f3Q0VsX5n4mfk36+XXevpZgaXL7/H45Y9bZcMcnbg0pRv5001Z8',
    'tvd2t7N521nnlmlSb9l8kvRL6IDadY5smTqPYhOTccajGC9knFN/zbZreN28mhyGHaxQU5YpeLwv0arv/K+5+Nvbz72zPZ2cnjy5',
    'KcpUldJJdkkvRI/OtsZtTYhsYMjhlg7jJeq9gNrtamlvaG1yfHZM2LypRefXzd68T7NSXqr9n3Njz74mG1r/AIiG/wCBYIeQ8M4K',
    'HhpVVp/c0W5zHIb+JYtnZcsd34FFRTfzaSSb/M/WrzvJ6eusGDbaxLuoyipJfladfYDd8fvY9/rfX2ceLJjvG01lrxNrE+7r5qjA',
    '6WzZMvU2N5JuTzrIsjbvxXBt390jW4+S3MW/+Phnk9ltvzJJSfdNP1tejo/Gpt7Gjsx2dbJ4MsLqVJ1aafZpr0bFja6Smuj9569+',
    'Y9iCzV6+XXa/pZ++KWf+6vMt+LyGsfhv08XiV19qv7Gp0uQ2uOyvJqZ5YpNU6ppr5NPs/ufbNzXI7OPLjzbTlDNFRnHwpKk7SSS7',
    'd+/agM/Xz6fMYtLjt2ObX2caWLBmxq4tN9vFF9/dd0abbwT1tzNgyNSniyOEmnabTabMzFz/ACmHXjr49txhBeGNRjcV8k6tfxNf',
    'JuUm5Sbbdtt22wN3HLPH0O4xk0snINSS914E6/ik/sfmcnk6Kx+Nt+XyDhG/ZOFtL7uzWPb2HpLS8z/AWTzfBS/Wqrur9Pa6H4vY',
    '/BLS8z/A8zzfBS/Xqrur9Pa6A2vVXjW/gUb/AAn4eH4av1fDSuvvf8hzzl/ZnELPf4ryJeO/XwX+hf2sw9XnOS0sCwa+21jTtRlF',
    'TS/K06+xibGxm288s+xlllySduUnbYGZwG5HU5fE8v8AwGZPDmT9HCXZ39F2f2M3b1pcFw+xrSdZ9zYeO/nig/X7t/wRoqMjd39r',
    'kMkcm3meWUIKCbSVJe3ZfX1A2+ZYnxXTkc1eU8mVTv0rzVf8j4c/+NfVGeNZPO81LCld1/ya+1ehrcu3nza2DXyZLxa6kscaS8Nu',
    '33St2/mZX9v8r+GWv+Nn5aXhTpeJL5KVXX3A6ZqP9+9l5LeVat4/A1bn4F6X2uro1GpyHE6WXYlhwclkyZcU8eSGWcGmmu7aST7e',
    'pqM3IbexuLcyZ5eeqrJFKLVJJVVeyRkbPP8AK7eCWHNttwmqklCMXJfJtJN/ctlMvP410dqeRflvYn+J8P8A73bw39v/ALDVcl0d',
    'vLPflvPj/D36ePv4q+xrdLkt3jpSlqbEsfjVSVJp/mnaf8Bu8luchKMtvYlk8CqKpJL8kqS/gQfDLhy4ZKOXHODaUkpJptP0ff2Z',
    '+D77e5sb2SOTZyvJKEFBNpKkvRdj40BAWhQEBaFAQFoUBAWhQEBaFAQFoUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA',
    'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAChQAChQAChQAChQAChQAChQAChQAChQACh',
    'QAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQAChQACh',
    'QAChQAChQAChQAChQAChQAChQFAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA',
    'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA',
    'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAf/9k=',
].join(''), 'base64');

export default AbbDoorbellProvider;
