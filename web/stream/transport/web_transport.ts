import { Api, apiWebTransportTicket } from "../../api"
import { CursorShapeMessage, StreamKeys, WebSocketClientboundMessage, WebSocketServerboundMessage } from "../../api_bindings"
import { ActiveGamepads, ClientInputEvent, ClientInputEvent_Tags, ControlPacket, ControlPacketConfig, controlPacketDeserialize, controlPacketSerialize, KeyAction, KeyModifiers, PacketDirection } from "../../uniffi/moonlight_common_bindings"
import { globalObject } from "../../util"
import { I16_MAX, U8_MAX } from "../buffer"
import { createControllerPacketBitflags } from "../gamepad"
import { Logger } from "../log"
import { buildPipeline, Pipe, Pipeline, pipelineInputType, pipelineToString } from "../pipeline"
import { DataPipe } from "../pipeline/pipes"
import { StatValue } from "../stats"
import { createSupportedVideoFormatsBits, getSelectedVideoCodec } from "../video"
import { generateControlPacketConfig, IControlStream, takeRelativeMouseStep, Transport, TransportConnectData, TransportOptions, TransportShutdown } from "./index"

const MSG_TYPE_JSON = 0x01
const MSG_TYPE_CONTROL = 0x02
const WT_VIDEO_STREAM_MAGIC = 0x10
const WT_AUDIO_STREAM_MAGIC = 0x11
const WT_AUDIO_DATAGRAM_TAG = 0x20
const WT_INPUT_DATAGRAM_TAG = 0x21

const MAX_CONTROL_FRAME_BYTES = 65_536
const MAX_VIDEO_FRAME_BYTES = 32 * 1024 * 1024
const MOUSE_SEND_INTERVAL_MS = 2

class ChunkReader {
    private reader: ReadableStreamDefaultReader<Uint8Array>
    private buf: Uint8Array<ArrayBuffer> = new Uint8Array(64 * 1024)
    private readPos = 0
    private writePos = 0
    private eof = false

    constructor(stream: ReadableStream<Uint8Array>) {
        this.reader = stream.getReader()
    }

    private compactAndEnsure(needed: number) {
        const unread = this.writePos - this.readPos
        if (this.buf.length - unread >= needed && this.readPos > 0) {
            this.buf.copyWithin(0, this.readPos, this.writePos)
            this.readPos = 0
            this.writePos = unread
            return
        }
        if (this.buf.length - this.writePos < needed) {
            if (unread + needed > MAX_VIDEO_FRAME_BYTES + 64) {
                throw new Error(`WebTransport ChunkReader buffer limit exceeded: ${unread + needed}`)
            }
            const newCap = Math.min(MAX_VIDEO_FRAME_BYTES + 64, Math.max(this.buf.length * 2, unread + needed))
            const next = new Uint8Array(new ArrayBuffer(newCap))
            if (unread > 0) {
                next.set(this.buf.subarray(this.readPos, this.writePos), 0)
            }
            this.buf = next
            this.readPos = 0
            this.writePos = unread
        }
    }

    async readExact(n: number): Promise<Uint8Array<ArrayBuffer> | null> {
        if (n === 0) {
            return new Uint8Array(new ArrayBuffer(0))
        }
        while (this.writePos - this.readPos < n) {
            if (this.eof) {
                return null
            }
            const { value, done } = await this.reader.read()
            if (done || !value) {
                this.eof = true
                return null
            }
            this.compactAndEnsure(value.length)
            this.buf.set(value, this.writePos)
            this.writePos += value.length
        }

        const slice = this.buf.slice(this.readPos, this.readPos + n)
        this.readPos += n
        if (this.readPos === this.writePos) {
            this.readPos = 0
            this.writePos = 0
        }
        return slice
    }

    async cancel(): Promise<void> {
        try {
            await this.reader.cancel()
        } catch {
            // ignore
        }
    }
}

function encodeWtControlFrame(msgType: number, payload: Uint8Array): Uint8Array {
    const out = new Uint8Array(5 + payload.length)
    out[0] = msgType
    const view = new DataView(out.buffer, out.byteOffset, out.byteLength)
    view.setUint32(1, payload.length, false)
    out.set(payload, 5)
    return out
}

export class WebTransportTransport implements Transport {
    readonly implementationName: string = "web_transport"

    readonly controlStream: WebTransportControlStream
    onconnect: ((connectData: TransportConnectData) => void) | null = null
    onclose: ((shutdown: TransportShutdown) => void) | null = null
    oncursorshape: ((shape: CursorShapeMessage) => void) | null = null

    private logger?: Logger
    private api: Api
    private transport: WebTransport | null = null
    private config: ControlPacketConfig

    private options: TransportOptions | null = null
    private connectData: TransportConnectData | null = null
    private wasConnected = false
    private closed = false

    private videoPipeline: DataPipe | null = null
    private audioPipeline: DataPipe | null = null
    private pendingVideoFrames: Array<Uint8Array<ArrayBuffer>> = []

    private latestGopId = 0
    private activeVideoReaders = new Map<number, ChunkReader>()
    private activeAudioReader: ChunkReader | null = null
    private videoBytesReceived = 0
    private videoFramesReceived = 0
    private relayStats: { rttMs: number, rttVarianceMs: number } | null = null
    private lastClientRttMs: number | null = null
    private statsTimer: number | null = null

    private onPongResolve: (() => void) | null = null
    private pendingPingPromise: Promise<number> | null = null

    constructor(api: Api, logger?: Logger) {
        this.api = api
        this.logger = logger
        this.config = generateControlPacketConfig()
        this.controlStream = new WebTransportControlStream(this.config)
    }

    private sendPingMessage(): void {
        const msg: WebSocketServerboundMessage = {
            Stats: { Ping: Math.floor(Math.random() * 100000) }
        }
        this.controlStream.sendJson(msg)
    }

    async startStream(options: TransportOptions, timeoutMs: number = 4000): Promise<void> {
        if (typeof WebTransport !== "function") {
            throw new Error("WebTransport API is not supported by this browser")
        }

        this.options = options
        const ticketResp = await apiWebTransportTicket(this.api)
        if (!ticketResp.enabled || !ticketResp.port || !ticketResp.ticket) {
            throw new Error("WebTransport is disabled on the server")
        }

        const rawHost = ticketResp.host || window.location.hostname
        const wtHost = rawHost.includes(":") && !rawHost.startsWith("[") ? `[${rawHost}]` : rawHost
        const wtUrl = `https://${wtHost}:${ticketResp.port}/stream`
        this.logger?.debug(`Connecting WebTransport QUIC to ${wtUrl}`)

        let transport: WebTransport
        try {
            transport = new WebTransport(wtUrl, { congestionControl: "low-latency" })
        } catch {
            transport = new WebTransport(wtUrl)
        }
        this.transport = transport

        let timeoutHandle: number | null = null
        let startResponseTimeoutHandle: number | null = null
        let bidiReader: ChunkReader | null = null
        const timeoutPromise = new Promise<never>((_, reject) => {
            timeoutHandle = globalObject().setTimeout(() => {
                reject(new Error(`WebTransport handshake timed out after ${timeoutMs}ms`))
            }, timeoutMs)
        })

        let firstFrame: { msgType: number, payload: Uint8Array } | null = null
        try {
            await Promise.race([transport.ready, timeoutPromise])
            this.controlStream.attachTransport(transport)

            const bidi = await Promise.race([transport.createBidirectionalStream(), timeoutPromise])
            const bidiWriter = bidi.writable.getWriter()
            bidiReader = new ChunkReader(bidi.readable)
            this.controlStream.attachBidiWriter(bidiWriter)

            const startPayload = new TextEncoder().encode(JSON.stringify({
                ticket: ticketResp.ticket,
                request: {
                    host_id: options.hostId,
                    app_id: options.appId,
                    width: options.width,
                    height: options.height,
                    fps: options.fps,
                    bitrate: options.bitrate,
                    hdr: options.hdr,
                    local_audio_play_mode: options.localAudioPlayMode,
                    supported_codecs: createSupportedVideoFormatsBits(options.supportedCodecs),
                    preferred_codecs: options.preferredCodecs ? createSupportedVideoFormatsBits(options.preferredCodecs) : 0,
                    hide_host_cursor: Boolean(options.hideHostCursor),
                }
            }))

            await Promise.race([
                this.controlStream.writeBidiRaw(encodeWtControlFrame(MSG_TYPE_JSON, startPayload), true),
                timeoutPromise,
            ])

            if (timeoutHandle != null) {
                globalObject().clearTimeout(timeoutHandle)
                timeoutHandle = null
            }

            const startTimeoutMs = Math.max(timeoutMs, 18000)
            const startTimeoutPromise = new Promise<never>((_, reject) => {
                startResponseTimeoutHandle = globalObject().setTimeout(() => {
                    reject(new Error(`WebTransport stream start timed out after ${startTimeoutMs}ms`))
                }, startTimeoutMs)
            })

            firstFrame = await Promise.race([this.readControlFrame(bidiReader), startTimeoutPromise])
        } catch (err) {
            if (bidiReader) {
                await bidiReader.cancel()
            }
            await this.closeInternal("failednoconnect")
            throw err
        } finally {
            if (timeoutHandle != null) {
                globalObject().clearTimeout(timeoutHandle)
                timeoutHandle = null
            }
            if (startResponseTimeoutHandle != null) {
                globalObject().clearTimeout(startResponseTimeoutHandle)
                startResponseTimeoutHandle = null
            }
        }

        if (!firstFrame || firstFrame.msgType !== MSG_TYPE_JSON) {
            await bidiReader.cancel()
            await this.closeInternal("failednoconnect")
            throw new Error("WebTransport server closed before stream response")
        }

        const msg = JSON.parse(new TextDecoder().decode(firstFrame.payload)) as WebSocketClientboundMessage
        if (!("Response" in msg)) {
            await bidiReader.cancel()
            await this.closeInternal("failednoconnect")
            throw new Error("Unexpected initial WebTransport message")
        }

        const response = msg.Response
        this.wasConnected = true
        this.connectData = {
            videoType: "data",
            videoSetup: {
                codec: getSelectedVideoCodec(response.video_codec) ?? "h264",
                width: options.width,
                height: options.height,
                fps: options.fps,
            },
            audioType: "data",
            audioSetup: {
                channels: response.audio_channel_count,
                sampleRate: response.audio_sample_rate,
                streams: response.audio_streams || response.audio_coupled_streams,
                coupledStreams: response.audio_coupled_streams,
                samplesPerFrame: response.audio_samples_per_frame,
                mapping: response.audio_mapping,
            },
            microphoneType: null,
            capabilities: { touch: true },
            appName: response.app_name ?? "Unknown",
        }

        // Start background loops before triggering onconnect
        this.runBidiReadLoop(bidiReader)
        this.runUniVideoAcceptLoop(transport)
        this.runDatagramReadLoop(transport)
        this.startHudStatsEmitter()

        transport.closed.then(() => {
            this.closeInternal(this.wasConnected ? "failed" : "failednoconnect")
        }).catch(() => {
            this.closeInternal(this.wasConnected ? "failed" : "failednoconnect")
        })

        if (this.onconnect) {
            this.onconnect(this.connectData)
        }
    }

    private async readControlFrame(reader: ChunkReader): Promise<{ msgType: number, payload: Uint8Array } | null> {
        const hdr = await reader.readExact(5)
        if (!hdr) {
            return null
        }
        const msgType = hdr[0]
        const len = new DataView(hdr.buffer, hdr.byteOffset, hdr.byteLength).getUint32(1, false)
        if (len > MAX_CONTROL_FRAME_BYTES) {
            throw new Error(`WebTransport control frame exceeded cap: ${len}`)
        }
        const payload = await reader.readExact(len)
        if (!payload) {
            return null
        }
        return { msgType, payload }
    }

    private async runBidiReadLoop(reader: ChunkReader) {
        const decoder = new TextDecoder()
        try {
            while (!this.closed) {
                const frame = await this.readControlFrame(reader)
                if (!frame) {
                    break
                }
                if (frame.msgType === MSG_TYPE_JSON) {
                    const msg = JSON.parse(decoder.decode(frame.payload)) as WebSocketClientboundMessage
                    if ("Stats" in msg) {
                        if ("Pong" in msg.Stats) {
                            this.onPongResolve?.()
                        } else if ("RelayRtt" in msg.Stats) {
                            this.relayStats = {
                                rttMs: msg.Stats.RelayRtt.rtt_ms,
                                rttVarianceMs: msg.Stats.RelayRtt.rtt_variance_ms,
                            }
                        }
                    } else if ("CursorShape" in msg) {
                        this.oncursorshape?.(msg.CursorShape)
                    }
                } else if (frame.msgType === MSG_TYPE_CONTROL) {
                    const ab = frame.payload.slice().buffer
                    const packet = controlPacketDeserialize(this.config, PacketDirection.ClientBound, ab)
                    if (packet && this.controlStream.onreceive) {
                        this.controlStream.onreceive(packet)
                    }
                }
            }
        } catch (err) {
            if (!this.closed) {
                this.logger?.debug(`WebTransport control loop error: ${err}`)
            }
        } finally {
            await reader.cancel()
            if (!this.closed) {
                void this.closeInternal("failed")
            }
        }
    }

    private async runUniVideoAcceptLoop(transport: WebTransport) {
        const acceptReader = transport.incomingUnidirectionalStreams.getReader()
        try {
            while (!this.closed) {
                const { value, done } = await acceptReader.read()
                if (done || !value) {
                    break
                }
                void this.readUniStream(value)
            }
        } catch (err) {
            if (!this.closed) {
                this.logger?.debug(`WebTransport uni stream accept error: ${err}`)
            }
        } finally {
            try {
                await acceptReader.cancel()
            } catch {
                // ignore
            }
        }
    }

    private async readUniStream(stream: ReadableStream<Uint8Array>) {
        const reader = new ChunkReader(stream)
        const magicBuf = await reader.readExact(1)
        if (!magicBuf) {
            await reader.cancel()
            return
        }
        const magic = magicBuf[0]
        if (magic === WT_AUDIO_STREAM_MAGIC) {
            await this.readAudioUniStream(reader)
            return
        }
        if (magic !== WT_VIDEO_STREAM_MAGIC) {
            await reader.cancel()
            return
        }
        await this.readVideoUniStream(reader)
    }

    private async readAudioUniStream(reader: ChunkReader) {
        if (this.activeAudioReader && this.activeAudioReader !== reader) {
            void this.activeAudioReader.cancel()
        }
        this.activeAudioReader = reader
        try {
            while (!this.closed) {
                const lenBuf = await reader.readExact(2)
                if (!lenBuf) {
                    break
                }
                const frameLen = new DataView(lenBuf.buffer, lenBuf.byteOffset, lenBuf.byteLength).getUint16(0, false)
                if (frameLen === 0) {
                    continue
                }
                const payload = await reader.readExact(frameLen)
                if (!payload) {
                    break
                }
                this.audioPipeline?.submitData(payload)
            }
        } catch (err) {
            if (!this.closed) {
                this.logger?.debug(`WebTransport audio uni stream ended: ${err}`)
            }
        } finally {
            if (this.activeAudioReader === reader) {
                this.activeAudioReader = null
            }
            await reader.cancel()
        }
    }

    private async readVideoUniStream(reader: ChunkReader) {
        let registeredGopId: number | null = null
        try {
            const gopBuf = await reader.readExact(4)
            if (!gopBuf) {
                return
            }
            const gopId = new DataView(gopBuf.buffer, gopBuf.byteOffset, gopBuf.byteLength).getUint32(0, false)
            registeredGopId = gopId
            this.activeVideoReaders.set(gopId, reader)
            if (gopId > this.latestGopId) {
                this.latestGopId = gopId
                for (const [oldId, oldReader] of this.activeVideoReaders) {
                    if (oldId < gopId) {
                        this.activeVideoReaders.delete(oldId)
                        void oldReader.cancel()
                    }
                }
            } else if (gopId < this.latestGopId) {
                return
            }
            if (this.activeVideoReaders.size > 4) {
                const oldest = this.activeVideoReaders.keys().next().value
                if (oldest !== undefined && oldest !== gopId) {
                    const r = this.activeVideoReaders.get(oldest)
                    this.activeVideoReaders.delete(oldest)
                    void r?.cancel()
                }
            }

            while (!this.closed && gopId >= this.latestGopId) {
                const lenBuf = await reader.readExact(4)
                if (!lenBuf) {
                    break
                }
                const payloadLen = new DataView(lenBuf.buffer, lenBuf.byteOffset, lenBuf.byteLength).getUint32(0, false)
                if (payloadLen < 5 || payloadLen > MAX_VIDEO_FRAME_BYTES) {
                    throw new Error(`Invalid WebTransport video frame length: ${payloadLen}`)
                }
                const payload = await reader.readExact(payloadLen)
                if (!payload || gopId < this.latestGopId) {
                    break
                }

                this.videoBytesReceived += payload.length
                this.videoFramesReceived += 1

                if (this.videoPipeline) {
                    this.videoPipeline.submitData(payload)
                    if ("pollRequestIdr" in this.videoPipeline && typeof this.videoPipeline.pollRequestIdr === "function" && this.videoPipeline.pollRequestIdr()) {
                        this.logger?.debug("requesting idr via WebTransport")
                        this.controlStream.sendRaw(new ControlPacket.RequestIdr())
                    }
                } else {
                    if (payload[0] === 1) {
                        this.pendingVideoFrames.length = 0
                    }
                    if (this.pendingVideoFrames.length < 4 && (this.pendingVideoFrames.length > 0 || payload[0] === 1)) {
                        this.pendingVideoFrames.push(payload)
                    }
                }
            }
        } catch (err) {
            if (!this.closed) {
                this.logger?.debug(`WebTransport video uni stream ended: ${err}`)
            }
        } finally {
            if (registeredGopId != null) {
                this.activeVideoReaders.delete(registeredGopId)
            }
            await reader.cancel()
        }
    }

    private async runDatagramReadLoop(transport: WebTransport) {
        const reader = transport.datagrams.readable.getReader()
        try {
            while (!this.closed) {
                const { value, done } = await reader.read()
                if (done || !value) {
                    break
                }
                if (value instanceof Uint8Array && value.length > 1 && value[0] === WT_AUDIO_DATAGRAM_TAG) {
                    this.audioPipeline?.submitData(value.slice(1))
                }
            }
        } catch (err) {
            if (!this.closed) {
                this.logger?.debug(`WebTransport datagram loop error: ${err}`)
            }
        } finally {
            try {
                await reader.cancel()
            } catch {
                // ignore
            }
        }
    }

    private startHudStatsEmitter() {
        let prevTs = performance.now()
        let prevBytes = this.videoBytesReceived
        let prevFrames = this.videoFramesReceived
        let inFlight = false

        this.statsTimer = globalObject().setInterval(async () => {
            if (inFlight || this.closed || !this.transport) {
                return
            }
            inFlight = true
            try {
                const now = performance.now()
                const dt = Math.max(0.05, (now - prevTs) / 1000)
                const dBytes = Math.max(0, this.videoBytesReceived - prevBytes)
                const dFrames = Math.max(0, this.videoFramesReceived - prevFrames)
                prevTs = now
                prevBytes = this.videoBytesReceived
                prevFrames = this.videoFramesReceived

                const bitrateMbps = (dBytes * 8) / dt / 1_000_000
                const fps = dFrames / dt

                let rttMs: number | null = this.lastClientRttMs
                if (typeof this.transport.getStats === "function") {
                    try {
                        const wtStats = await this.transport.getStats()
                        if (this.closed) return
                        const candidate = wtStats.smoothedRtt ?? wtStats.rtt ?? wtStats.minRtt
                        if (typeof candidate === "number" && Number.isFinite(candidate)) {
                            rttMs = candidate
                        }
                    } catch {
                        // fall back to app ping RTT
                    }
                }
                if (rttMs === null && !this.closed) {
                    try {
                        rttMs = await Promise.race([
                            this.doPing(),
                            new Promise<number>(resolve => globalObject().setTimeout(() => resolve(this.lastClientRttMs ?? 0), 400))
                        ])
                        if (this.closed) return
                        if (rttMs > 0) {
                            this.lastClientRttMs = rttMs
                        }
                    } catch {
                        // ignore
                    }
                }

                if (this.closed) {
                    return
                }

                window.dispatchEvent(new CustomEvent("ml-wt-stats", {
                    detail: {
                        connected: true,
                        rttMs,
                        relayRttMs: this.relayStats?.rttMs ?? null,
                        bitrateMbps,
                        fps,
                        codec: this.connectData?.videoSetup.codec?.toUpperCase() ?? null,
                        resolution: this.connectData ? `${this.connectData.videoSetup.width}×${this.connectData.videoSetup.height}` : null,
                    }
                }))
            } finally {
                inFlight = false
            }
        }, 500)
    }

    async connectVideoPipeline(pipeline: Pipeline): Promise<Pipe> {
        if (!this.connectData) {
            throw "webtransport stream not yet connected!"
        }
        const inputType = pipelineInputType(pipeline)
        if (inputType !== "data") {
            throw `invalid webtransport video pipeline ${pipelineToString(pipeline)}`
        }
        this.videoPipeline = await buildPipeline(pipeline, this.logger) as DataPipe
        if (this.pendingVideoFrames.length > 0) {
            for (const buffered of this.pendingVideoFrames.splice(0)) {
                this.videoPipeline.submitData(buffered)
            }
        } else {
            this.controlStream.sendRaw(new ControlPacket.RequestIdr())
        }
        return this.videoPipeline
    }

    async connectAudioPipeline(pipeline: Pipeline): Promise<Pipe> {
        if (!this.connectData) {
            throw "webtransport stream not yet connected!"
        }
        const inputType = pipelineInputType(pipeline)
        if (inputType !== "data") {
            throw `invalid webtransport audio pipeline ${pipelineToString(pipeline)}`
        }
        this.audioPipeline = await buildPipeline(pipeline, this.logger) as DataPipe
        return this.audioPipeline
    }

    async connectMicrophonePipeline(_pipeline: Pipeline): Promise<Pipe | null> {
        return null
    }

    async getStats(): Promise<Record<string, StatValue>> {
        const out: Record<string, StatValue> = {}
        if (this.connectData) {
            out.transport = "WebTransport (HTTP/3 QUIC)"
            out.codec = this.connectData.videoSetup.codec
            out.resolution = `Width: ${this.connectData.videoSetup.width}, Height: ${this.connectData.videoSetup.height}, Fps: ${this.connectData.videoSetup.fps}`
        }
        if (this.relayStats) {
            out.hostToRelayRttMs = this.relayStats.rttMs
            out.hostToRelayRttVarianceMs = this.relayStats.rttVarianceMs
        }
        out.relayToClientRttMs = await this.doPing()
        return out
    }

    private async doPing(): Promise<number> {
        if (this.closed) {
            return 0
        }
        if (this.pendingPingPromise) {
            return await this.pendingPingPromise
        }
        this.pendingPingPromise = new Promise<number>(resolve => {
            const start = performance.now()
            this.onPongResolve = () => {
                this.onPongResolve = null
                this.pendingPingPromise = null
                const rtt = this.closed ? 0 : performance.now() - start
                if (!this.closed) {
                    this.lastClientRttMs = rtt
                }
                resolve(rtt)
            }
        })
        this.sendPingMessage()
        return await this.pendingPingPromise
    }

    async close(): Promise<void> {
        await this.closeInternal("disconnect")
    }

    private async closeInternal(reason: TransportShutdown): Promise<void> {
        if (this.closed) {
            return
        }
        this.closed = true
        if (this.statsTimer != null) {
            globalObject().clearInterval(this.statsTimer)
            this.statsTimer = null
        }
        this.pendingVideoFrames.length = 0
        if (this.activeAudioReader) {
            void this.activeAudioReader.cancel()
            this.activeAudioReader = null
        }
        for (const oldReader of this.activeVideoReaders.values()) {
            void oldReader.cancel()
        }
        this.activeVideoReaders.clear()
        this.onPongResolve?.()
        this.onPongResolve = null
        this.pendingPingPromise = null
        this.controlStream.close()
        try {
            this.transport?.close()
        } catch {
            // ignore
        }
        this.transport = null
        window.dispatchEvent(new CustomEvent("ml-wt-stats", { detail: { connected: false } }))
        if (this.onclose) {
            this.onclose(reason)
        }
    }
}

class WebTransportControlStream implements IControlStream {
    onreceive: ((packet: ControlPacket) => void) | null = null

    private config: ControlPacketConfig
    private closed = false

    private dgramWriter: WritableStreamDefaultWriter<Uint8Array> | null = null
    private maxDatagramSize = 1150
    private bidiWriter: WritableStreamDefaultWriter<Uint8Array> | null = null
    private bidiWriteQueue: Promise<void> = Promise.resolve()

    private mouseFlushTimer: number | null = null
    private lastMouseSendMs = 0
    private mouseState:
        { x: number, y: number, referenceWidth: number, referenceHeight: number } |
        { moveX: number, moveY: number }
        = { moveX: 0, moveY: 0 }
    private lastSentMouseAbsolute: { x: number, y: number, referenceWidth: number, referenceHeight: number } | null = null

    private currentPressedKeys: Set<number> = new Set()
    private controllerStates: Array<boolean> = new Array(16).fill(false)

    constructor(config: ControlPacketConfig) {
        this.config = config
    }

    attachTransport(transport: WebTransport) {
        try {
            this.dgramWriter = transport.datagrams.writable.getWriter()
            this.maxDatagramSize = transport.datagrams.maxDatagramSize || 1150
        } catch {
            this.dgramWriter = null
        }
    }

    attachBidiWriter(writer: WritableStreamDefaultWriter<Uint8Array>) {
        this.bidiWriter = writer
    }

    writeBidiRaw(bytes: Uint8Array, throwOnError: boolean = false): Promise<void> {
        if (this.closed || !this.bidiWriter) {
            return throwOnError ? Promise.reject(new Error("WebTransport bidi writer closed")) : Promise.resolve()
        }
        const writer = this.bidiWriter
        const next = this.bidiWriteQueue.then(() => writer.write(bytes))
        this.bidiWriteQueue = next.catch(() => { })
        return throwOnError ? next : this.bidiWriteQueue
    }

    sendJson(message: WebSocketServerboundMessage): void {
        const bytes = new TextEncoder().encode(JSON.stringify(message))
        void this.writeBidiRaw(encodeWtControlFrame(MSG_TYPE_JSON, bytes))
    }

    sendRaw(packet: ControlPacket): void {
        if (this.closed) {
            return
        }
        const serialized = controlPacketSerialize(this.config, packet)
        if (!serialized) {
            return
        }
        void this.writeBidiRaw(encodeWtControlFrame(MSG_TYPE_CONTROL, new Uint8Array(serialized)))
    }

    private sendDatagramControl(packet: ControlPacket): boolean {
        if (this.closed) {
            return false
        }
        const serialized = controlPacketSerialize(this.config, packet)
        if (!serialized) {
            return false
        }
        const raw = new Uint8Array(serialized)
        if (this.dgramWriter && 1 + raw.length <= this.maxDatagramSize) {
            const payload = new Uint8Array(1 + raw.length)
            payload[0] = WT_INPUT_DATAGRAM_TAG
            payload.set(raw, 1)
            void this.dgramWriter.write(payload).catch(() => { })
            return true
        }
        void this.writeBidiRaw(encodeWtControlFrame(MSG_TYPE_CONTROL, raw))
        return true
    }

    private boundFlushMouseTimer = () => {
        this.mouseFlushTimer = null
        this.flushMouse(true)
    }

    private flushMouse(force: boolean) {
        if (this.closed) {
            return
        }
        const now = performance.now()
        const elapsed = now - this.lastMouseSendMs
        if (!force && elapsed < MOUSE_SEND_INTERVAL_MS) {
            if (this.mouseFlushTimer == null) {
                const waitMs = Math.max(1, Math.ceil(MOUSE_SEND_INTERVAL_MS - elapsed))
                this.mouseFlushTimer = globalObject().setTimeout(this.boundFlushMouseTimer, waitMs)
            }
            return
        }
        if (this.mouseFlushTimer != null) {
            globalObject().clearTimeout(this.mouseFlushTimer)
            this.mouseFlushTimer = null
        }

        if ("x" in this.mouseState) {
            const changed = !this.lastSentMouseAbsolute
                || this.lastSentMouseAbsolute.x !== this.mouseState.x
                || this.lastSentMouseAbsolute.y !== this.mouseState.y
                || this.lastSentMouseAbsolute.referenceWidth !== this.mouseState.referenceWidth
                || this.lastSentMouseAbsolute.referenceHeight !== this.mouseState.referenceHeight
            if (changed) {
                const candidate = { ...this.mouseState }
                if (this.sendDatagramControl(new ControlPacket.MouseMoveAbsolute({
                    x: candidate.x,
                    y: candidate.y,
                    referenceWidth: candidate.referenceWidth,
                    referenceHeight: candidate.referenceHeight,
                    unused: 0,
                }))) {
                    this.lastSentMouseAbsolute = candidate
                    this.lastMouseSendMs = now
                }
            }
        } else {
            this.lastSentMouseAbsolute = null
            const step = takeRelativeMouseStep(this.mouseState)
            if (step) {
                if (this.sendDatagramControl(new ControlPacket.MouseMoveRelative({
                    deltaX: step.dx,
                    deltaY: step.dy,
                }))) {
                    this.mouseState.moveX -= step.dx
                    this.mouseState.moveY -= step.dy
                    this.lastMouseSendMs = now
                }
            }
        }
    }

    send(input: ClientInputEvent): void {
        const LI_ROT_UNKNOWN = 65535
        const LI_TILT_UNKNOWN = 255
        const MC_HEADER_B = 0x001A
        const MC_MID_B = 0x0014
        const MC_TAIL_A = 0x009C
        const MC_TAIL_B = 0x0055

        let controllerNumber: number
        switch (input.tag) {
            case ClientInputEvent_Tags.MouseMoveAbsolute:
                this.mouseState = {
                    x: input.inner.x,
                    y: input.inner.y,
                    referenceWidth: input.inner.referenceWidth,
                    referenceHeight: input.inner.referenceHeight,
                }
                this.flushMouse(false)
                break
            case ClientInputEvent_Tags.MouseMoveRelative:
                if ("moveX" in this.mouseState) {
                    this.mouseState.moveX += input.inner.deltaX
                    this.mouseState.moveY += input.inner.deltaY
                } else {
                    this.mouseState = {
                        moveX: input.inner.deltaX,
                        moveY: input.inner.deltaY,
                    }
                }
                this.flushMouse(false)
                break
            case ClientInputEvent_Tags.MouseScrollVertical:
                this.sendRaw(new ControlPacket.MouseScroll({
                    scrollAmount1: input.inner.scrollY,
                    scrollAmount2: input.inner.scrollY,
                    zero: 0,
                }))
                break
            case ClientInputEvent_Tags.MouseScrollHorizontal:
                this.sendRaw(new ControlPacket.MouseHorizontalScroll({
                    scrollAmount: input.inner.scrollX,
                }))
                break
            case ClientInputEvent_Tags.MouseButton:
                this.flushMouse(true)
                this.sendRaw(new ControlPacket.MouseButton({
                    action: input.inner.action,
                    button: input.inner.button,
                }))
                break
            case ClientInputEvent_Tags.Keyboard:
                if (input.inner.action == KeyAction.Down) {
                    this.currentPressedKeys.add(input.inner.keyCode)
                } else {
                    this.currentPressedKeys.delete(input.inner.keyCode)
                }
                this.sendRaw(new ControlPacket.Keyboard({
                    action: input.inner.action,
                    flags: input.inner.flags,
                    keyCode: input.inner.keyCode,
                    modifiers: this.currentModifiers(),
                    zero: 0,
                }))
                break
            case ClientInputEvent_Tags.ControllerConnect:
                controllerNumber = input.inner.controllerNumber % 16
                this.controllerStates[controllerNumber] = true
                this.sendRaw(new ControlPacket.ControllerArrival({
                    controllerNumber,
                    ty: input.inner.ty,
                    supportedButtons: input.inner.supportedButtons,
                    capabilities: input.inner.capabilities,
                }))
                break
            case ClientInputEvent_Tags.ControllerState:
                controllerNumber = input.inner.controllerNumber % 16
                if (this.controllerStates[controllerNumber]) {
                    const controllerBitflags = createControllerPacketBitflags(input.inner.pressedButtons)
                    this.sendDatagramControl(new ControlPacket.ControllerState({
                        headerB: MC_HEADER_B,
                        controllerNumber,
                        activeGamepadMask: this.getControllerMask(),
                        midB: MC_MID_B,
                        buttonFlags: controllerBitflags & 0xFFFF,
                        leftTrigger: Math.min(Math.max(input.inner.leftTrigger, 0), 1) * U8_MAX,
                        rightTrigger: Math.min(Math.max(input.inner.rightTrigger, 0), 1) * U8_MAX,
                        leftStickX: Math.min(Math.max(input.inner.leftStickX, -1), 1) * I16_MAX,
                        leftStickY: Math.min(Math.max(input.inner.leftStickY, -1), 1) * I16_MAX,
                        rightStickX: Math.min(Math.max(input.inner.rightStickX, -1), 1) * I16_MAX,
                        rightStickY: Math.min(Math.max(input.inner.rightStickY, -1), 1) * I16_MAX,
                        tailA: MC_TAIL_A,
                        buttonFlags2: (controllerBitflags >> 16) & 0xFFFF,
                        tailB: MC_TAIL_B,
                    }))
                }
                break
            case ClientInputEvent_Tags.ControllerDisconnect:
                controllerNumber = input.inner.controllerNumber % 16
                this.controllerStates[controllerNumber] = false
                this.sendRaw(new ControlPacket.ControllerState({
                    controllerNumber,
                    activeGamepadMask: this.getControllerMask(),
                    buttonFlags: 0,
                    buttonFlags2: 0,
                    headerB: 0,
                    leftStickX: 0,
                    leftStickY: 0,
                    leftTrigger: 0,
                    midB: 0,
                    rightStickX: 0,
                    rightStickY: 0,
                    rightTrigger: 0,
                    tailA: 0,
                    tailB: 0,
                }))
                break
            case ClientInputEvent_Tags.Touch:
                this.sendRaw(new ControlPacket.Touch({
                    eventType: input.inner.eventType,
                    reserved: 0,
                    pointerId: input.inner.pointerId,
                    x: input.inner.x,
                    y: input.inner.y,
                    rotation: input.inner.rotation ?? LI_ROT_UNKNOWN,
                    contactAreaMajor: input.inner.contactAreaMajor,
                    contactAreaMinor: input.inner.contactAreaMinor,
                    pressureOrDistance: input.inner.pressureOrDistance,
                }))
                break
            case ClientInputEvent_Tags.Pen:
                this.sendRaw(new ControlPacket.Pen({
                    eventType: input.inner.eventType,
                    toolType: input.inner.toolType,
                    buttons: input.inner.buttons,
                    zero: 0,
                    x: input.inner.x,
                    y: input.inner.y,
                    pressureOrDistance: input.inner.pressureOrDistance,
                    rotation: input.inner.rotation ?? LI_ROT_UNKNOWN,
                    tilt: input.inner.tilt ?? LI_TILT_UNKNOWN,
                    zero2: 0,
                    contactAreaMajor: input.inner.contactAreaMajor,
                    contactAreaMinor: input.inner.contactAreaMinor,
                }))
                break
            default:
                throw "tried to send an unknown input to the server"
        }
    }

    private currentModifiers(): KeyModifiers {
        return {
            shift: this.currentPressedKeys.has(StreamKeys.VK_SHIFT)
                || this.currentPressedKeys.has(StreamKeys.VK_LSHIFT)
                || this.currentPressedKeys.has(StreamKeys.VK_RSHIFT),
            meta: this.currentPressedKeys.has(StreamKeys.VK_LWIN)
                || this.currentPressedKeys.has(StreamKeys.VK_RWIN),
            ctrl: this.currentPressedKeys.has(StreamKeys.VK_CONTROL)
                || this.currentPressedKeys.has(StreamKeys.VK_LCONTROL)
                || this.currentPressedKeys.has(StreamKeys.VK_RCONTROL),
            alt: this.currentPressedKeys.has(StreamKeys.VK_MENU)
                || this.currentPressedKeys.has(StreamKeys.VK_LMENU)
                || this.currentPressedKeys.has(StreamKeys.VK_RMENU),
        }
    }

    private getControllerMask(): ActiveGamepads {
        const gamepads: Record<string, boolean> = {}
        for (let i = 0; i < 16; i++) {
            gamepads[`gamepad${i + 1}`] = this.controllerStates[i]
        }
        return gamepads as ActiveGamepads
    }

    close(): void {
        if (this.closed) {
            return
        }
        this.closed = true
        if (this.mouseFlushTimer != null) {
            globalObject().clearTimeout(this.mouseFlushTimer)
            this.mouseFlushTimer = null
        }
        void this.dgramWriter?.close().catch(() => { })
        void this.bidiWriter?.close().catch(() => { })
        this.dgramWriter = null
        this.bidiWriter = null
    }
}
