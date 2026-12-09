(() => {
    "use strict";

    const HUD_HIDDEN_KEY = "cHudHidden";
    const HUD_EXPANDED_KEY = "cHudExpanded";

    // --- 1. Wrap RTCPeerConnection & WebSocket before stream.js loads ---
    const trackedPeers = new Set();
    const NativePeerConnection = window.RTCPeerConnection;

    if (typeof NativePeerConnection === "function") {
        const WrappedPeerConnection = function (config, constraints) {
            const pc = arguments.length > 1
                ? new NativePeerConnection(config, constraints)
                : new NativePeerConnection(config);
            trackedPeers.add(pc);
            pc.addEventListener("connectionstatechange", () => {
                if (pc.connectionState === "closed" || pc.connectionState === "failed") {
                    trackedPeers.delete(pc);
                }
            });
            return pc;
        };
        WrappedPeerConnection.prototype = NativePeerConnection.prototype;
        Object.setPrototypeOf(WrappedPeerConnection, NativePeerConnection);
        if (typeof NativePeerConnection.generateCertificate === "function") {
            WrappedPeerConnection.generateCertificate = NativePeerConnection.generateCertificate.bind(NativePeerConnection);
        }
        window.RTCPeerConnection = WrappedPeerConnection;
    }

    let wsConnected = false;
    let wsBytesReceived = 0;
    const NativeWebSocket = window.WebSocket;
    if (typeof NativeWebSocket === "function") {
        const WrappedWebSocket = function (url, protocols) {
            const ws = arguments.length > 1
                ? new NativeWebSocket(url, protocols)
                : new NativeWebSocket(url);
            const urlStr = String(url || "");
            if (urlStr.includes("/host/stream/web_socket")) {
                ws.addEventListener("open", () => {
                    wsConnected = true;
                });
                ws.addEventListener("close", () => {
                    wsConnected = false;
                });
                ws.addEventListener("error", () => {
                    wsConnected = false;
                });
                ws.addEventListener("message", (ev) => {
                    if (ev.data instanceof ArrayBuffer) {
                        wsBytesReceived += ev.data.byteLength;
                    } else if (typeof Blob !== "undefined" && ev.data instanceof Blob) {
                        wsBytesReceived += ev.data.size;
                    } else if (typeof ev.data === "string") {
                        wsBytesReceived += ev.data.length;
                    }
                });
            }
            return ws;
        };
        WrappedWebSocket.prototype = NativeWebSocket.prototype;
        Object.setPrototypeOf(WrappedWebSocket, NativeWebSocket);
        WrappedWebSocket.CONNECTING = NativeWebSocket.CONNECTING;
        WrappedWebSocket.OPEN = NativeWebSocket.OPEN;
        WrappedWebSocket.CLOSING = NativeWebSocket.CLOSING;
        WrappedWebSocket.CLOSED = NativeWebSocket.CLOSED;
        window.WebSocket = WrappedWebSocket;
    }

    let wtActive = false;
    window.addEventListener("ml-wt-stats", (ev) => {
        const d = ev && ev.detail;
        if (d && d.connected) {
            wtActive = true;
            state.transport = "WebTransport QUIC";
            if (typeof d.rttMs === "number" && Number.isFinite(d.rttMs)) {
                state.vpsToClientMs = d.rttMs;
            }
            if (typeof d.relayRttMs === "number" && Number.isFinite(d.relayRttMs)) {
                state.pcToVpsMs = d.relayRttMs;
            }
            if (typeof d.bitrateMbps === "number" && Number.isFinite(d.bitrateMbps)) {
                state.bitrateMbps = d.bitrateMbps;
            }
            if (typeof d.fps === "number" && Number.isFinite(d.fps)) {
                state.fps = d.fps;
            }
            if (typeof d.codec === "string" && d.codec) {
                state.codec = d.codec;
            }
            if (typeof d.resolution === "string" && d.resolution) {
                state.resolution = d.resolution;
            }
            state.jitterBufMs = 0;
            if (state.lossPct === null) {
                state.lossPct = 0;
            }
            renderHud();
        } else {
            wtActive = false;
            state.transport = "Đang nối...";
            state.vpsToClientMs = null;
            state.jitterBufMs = null;
            state.lossPct = null;
            renderHud();
        }
    });

    // --- 2. Canvas / Video DOM FPS hooks (for Android WebCodecs & WebSocket fallback) ---
    let domFrameCount = 0;
    let hookedVideoEl = null;

    if (typeof CanvasRenderingContext2D === "function" && CanvasRenderingContext2D.prototype.drawImage) {
        const origDrawImage = CanvasRenderingContext2D.prototype.drawImage;
        CanvasRenderingContext2D.prototype.drawImage = function () {
            if (this && this.canvas && this.canvas.classList && this.canvas.classList.contains("video-stream")) {
                domFrameCount += 1;
            }
            return origDrawImage.apply(this, arguments);
        };
    }

    if (typeof ImageBitmapRenderingContext === "function" && ImageBitmapRenderingContext.prototype.transferFromImageBitmap) {
        const origTransfer = ImageBitmapRenderingContext.prototype.transferFromImageBitmap;
        ImageBitmapRenderingContext.prototype.transferFromImageBitmap = function () {
            if (this && this.canvas && this.canvas.classList && this.canvas.classList.contains("video-stream")) {
                domFrameCount += 1;
            }
            return origTransfer.apply(this, arguments);
        };
    }

    function ensureVideoFrameHook() {
        const videoEl = document.querySelector("video.video-stream");
        if (!videoEl || videoEl === hookedVideoEl) return videoEl;
        hookedVideoEl = videoEl;
        if (typeof videoEl.requestVideoFrameCallback === "function") {
            const onFrame = () => {
                domFrameCount += 1;
                if (videoEl.isConnected) {
                    videoEl.requestVideoFrameCallback(onFrame);
                }
            };
            videoEl.requestVideoFrameCallback(onFrame);
        }
        return videoEl;
    }

    // --- 3. State ---
    const state = {
        vpsToClientMs: null,
        pcToVpsMs: null,
        fullHttpMs: null,
        bitrateMbps: null,
        fps: null,
        resolution: null,
        codec: null,
        decodeMs: null,
        jitterBufMs: null,
        jitterMs: null,
        lossPct: null,
        transport: "Đang nối...",
    };

    const prev = {
        ts: null,
        bytesReceived: null,
        framesDecoded: null,
        framesReceived: null,
        totalDecodeTime: null,
        jitterBufferDelay: null,
        jitterBufferEmittedCount: null,
        packetsReceived: null,
        packetsLost: null,
        domTs: null,
        domFrames: 0,
        videoQualityFrames: null,
        wsBytes: 0,
        wsTs: null,
    };

    function resetWebRtcPrev() {
        prev.ts = null;
        prev.bytesReceived = null;
        prev.framesDecoded = null;
        prev.framesReceived = null;
        prev.totalDecodeTime = null;
        prev.jitterBufferDelay = null;
        prev.jitterBufferEmittedCount = null;
        prev.packetsReceived = null;
        prev.packetsLost = null;
    }

    function safeGetStorage(key) {
        try {
            return localStorage.getItem(key);
        } catch {
            return null;
        }
    }

    function safeSetStorage(key, val) {
        try {
            localStorage.setItem(key, val);
        } catch {
            // ignore storage errors
        }
    }

    function pickActivePeer() {
        let fallback = null;
        for (const pc of trackedPeers) {
            if (pc.connectionState === "closed" || pc.connectionState === "failed") {
                trackedPeers.delete(pc);
                continue;
            }
            if (pc.connectionState === "connected") return pc;
            fallback = pc;
        }
        return fallback;
    }

    // --- 4. Multi-source stats sampler (500ms) ---
    let samplingStats = false;
    async function sampleStats() {
        if (samplingStats) return;
        samplingStats = true;
        try {
            let webrtcFps = null;
            let webrtcBitrate = null;
            const pc = pickActivePeer();

            if (pc) {
                try {
                    const stats = await pc.getStats();
                    let selectedPairId = null;
                    let activePair = null;
                    let fallbackPair = null;
                    let videoInbound = null;
                    const codecs = new Map();

                    stats.forEach((report) => {
                        if (report.type === "transport" && report.selectedCandidatePairId) {
                            selectedPairId = report.selectedCandidatePairId;
                        } else if (report.type === "codec" && typeof report.mimeType === "string" && report.mimeType.startsWith("video/")) {
                            codecs.set(report.id, report.mimeType.slice(6).toUpperCase());
                        } else if (report.type === "inbound-rtp" && report.kind === "video") {
                            videoInbound = report;
                        }
                    });

                    stats.forEach((report) => {
                        if (report.type !== "candidate-pair") return;
                        if (selectedPairId && report.id === selectedPairId) {
                            activePair = report;
                        } else if (report.state === "succeeded" && (report.nominated || report.selected)) {
                            if (!activePair) activePair = report;
                        } else if (typeof report.currentRoundTripTime === "number" && report.currentRoundTripTime > 0) {
                            if (!fallbackPair) fallbackPair = report;
                        }
                    });

                    const pair = activePair || fallbackPair;
                    if (pair && typeof pair.currentRoundTripTime === "number" && pair.currentRoundTripTime >= 0) {
                        state.vpsToClientMs = pair.currentRoundTripTime * 1000;
                        state.transport = "WebRTC UDP";
                    }

                    if (videoInbound) {
                        if (videoInbound.frameWidth && videoInbound.frameHeight) {
                            state.resolution = `${videoInbound.frameWidth}×${videoInbound.frameHeight}`;
                        }
                        if (videoInbound.codecId && codecs.has(videoInbound.codecId)) {
                            state.codec = codecs.get(videoInbound.codecId);
                        }
                        if (typeof videoInbound.jitter === "number") {
                            state.jitterMs = videoInbound.jitter * 1000;
                        }

                        const nowTs = videoInbound.timestamp || performance.now();
                        if (prev.ts !== null && nowTs > prev.ts) {
                            const dtSec = (nowTs - prev.ts) / 1000;

                            if (typeof videoInbound.bytesReceived === "number" && prev.bytesReceived !== null) {
                                const dBytes = Math.max(0, videoInbound.bytesReceived - prev.bytesReceived);
                                webrtcBitrate = (dBytes * 8) / dtSec / 1_000_000;
                            }

                            const dDecoded = (typeof videoInbound.framesDecoded === "number" && prev.framesDecoded !== null)
                                ? Math.max(0, videoInbound.framesDecoded - prev.framesDecoded)
                                : 0;
                            const dRecvFrames = (typeof videoInbound.framesReceived === "number" && prev.framesReceived !== null)
                                ? Math.max(0, videoInbound.framesReceived - prev.framesReceived)
                                : 0;

                            if (typeof videoInbound.framesPerSecond === "number" && videoInbound.framesPerSecond > 0) {
                                webrtcFps = videoInbound.framesPerSecond;
                            } else if (dDecoded > 0) {
                                webrtcFps = dDecoded / dtSec;
                            } else if (dRecvFrames > 0) {
                                webrtcFps = dRecvFrames / dtSec;
                            }

                            if (dDecoded > 0 && typeof videoInbound.totalDecodeTime === "number" && prev.totalDecodeTime !== null) {
                                const dDec = Math.max(0, videoInbound.totalDecodeTime - prev.totalDecodeTime);
                                state.decodeMs = (dDec / dDecoded) * 1000;
                            }

                            if (
                                typeof videoInbound.jitterBufferDelay === "number" &&
                                typeof videoInbound.jitterBufferEmittedCount === "number" &&
                                prev.jitterBufferDelay !== null &&
                                prev.jitterBufferEmittedCount !== null
                            ) {
                                const dEmitted = videoInbound.jitterBufferEmittedCount - prev.jitterBufferEmittedCount;
                                if (dEmitted > 0) {
                                    const dDelay = Math.max(0, videoInbound.jitterBufferDelay - prev.jitterBufferDelay);
                                    state.jitterBufMs = (dDelay / dEmitted) * 1000;
                                }
                            }

                            if (
                                typeof videoInbound.packetsReceived === "number" &&
                                typeof videoInbound.packetsLost === "number" &&
                                prev.packetsReceived !== null &&
                                prev.packetsLost !== null
                            ) {
                                const dRecv = Math.max(0, videoInbound.packetsReceived - prev.packetsReceived);
                                const dLost = Math.max(0, videoInbound.packetsLost - prev.packetsLost);
                                const totalPkt = dRecv + dLost;
                                if (totalPkt > 0) {
                                    state.lossPct = (dLost / totalPkt) * 100;
                                } else if (dRecv === 0 && dLost === 0) {
                                    state.lossPct = 0;
                                }
                            }
                        } else if (typeof videoInbound.framesPerSecond === "number" && videoInbound.framesPerSecond > 0) {
                            webrtcFps = videoInbound.framesPerSecond;
                        }

                        prev.ts = nowTs;
                        prev.bytesReceived = typeof videoInbound.bytesReceived === "number" ? videoInbound.bytesReceived : null;
                        prev.framesDecoded = typeof videoInbound.framesDecoded === "number" ? videoInbound.framesDecoded : null;
                        prev.framesReceived = typeof videoInbound.framesReceived === "number" ? videoInbound.framesReceived : null;
                        prev.totalDecodeTime = typeof videoInbound.totalDecodeTime === "number" ? videoInbound.totalDecodeTime : null;
                        prev.jitterBufferDelay = typeof videoInbound.jitterBufferDelay === "number" ? videoInbound.jitterBufferDelay : null;
                        prev.jitterBufferEmittedCount = typeof videoInbound.jitterBufferEmittedCount === "number" ? videoInbound.jitterBufferEmittedCount : null;
                        prev.packetsReceived = typeof videoInbound.packetsReceived === "number" ? videoInbound.packetsReceived : null;
                        prev.packetsLost = typeof videoInbound.packetsLost === "number" ? videoInbound.packetsLost : null;
                    } else {
                        resetWebRtcPrev();
                    }
                } catch {
                    // Peer may be closing
                }
            } else if (!wtActive) {
                state.vpsToClientMs = null;
                resetWebRtcPrev();
            }

            if (wtActive) {
                return;
            }

            // WebSocket fallback bitrate & transport label
            const now = performance.now();
            if (webrtcBitrate !== null) {
                state.bitrateMbps = webrtcBitrate;
            } else if (wsConnected) {
                state.transport = "WebSocket TCP";
                if (prev.wsTs !== null && now > prev.wsTs) {
                    const dtWs = (now - prev.wsTs) / 1000;
                    const dWsBytes = Math.max(0, wsBytesReceived - prev.wsBytes);
                    state.bitrateMbps = (dWsBytes * 8) / dtWs / 1_000_000;
                }
                prev.wsTs = now;
                prev.wsBytes = wsBytesReceived;
            }

            // Fallback DOM FPS & Resolution (<video> / <canvas>)
            const videoEl = ensureVideoFrameHook();
            const canvasEl = document.querySelector("canvas.video-stream");

            if (!state.resolution) {
                if (videoEl && videoEl.videoWidth > 0 && videoEl.videoHeight > 0) {
                    state.resolution = `${videoEl.videoWidth}×${videoEl.videoHeight}`;
                } else if (canvasEl && canvasEl.width > 0 && canvasEl.height > 0) {
                    state.resolution = `${canvasEl.width}×${canvasEl.height}`;
                }
            }

            if (webrtcFps !== null) {
                state.fps = webrtcFps;
            } else {
                let domFps = null;
                if (prev.domTs !== null && now > prev.domTs) {
                    const dtDom = (now - prev.domTs) / 1000;
                    const dDom = domFrameCount - prev.domFrames;
                    if (dDom > 0) {
                        domFps = dDom / dtDom;
                    } else if (videoEl && typeof videoEl.getVideoPlaybackQuality === "function") {
                        const qTotal = videoEl.getVideoPlaybackQuality().totalVideoFrames;
                        if (prev.videoQualityFrames !== null && qTotal >= prev.videoQualityFrames) {
                            const dq = qTotal - prev.videoQualityFrames;
                            if (dq > 0) domFps = dq / dtDom;
                        }
                        prev.videoQualityFrames = qTotal;
                    }
                }
                prev.domTs = now;
                prev.domFrames = domFrameCount;
                if (domFps !== null) {
                    state.fps = state.fps === null ? domFps : state.fps * 0.5 + domFps * 0.5;
                }
            }
        } finally {
            samplingStats = false;
        }
    }

    // --- 5. Hop 1 probe: PC nhà <-> VPS (4s interval) ---
    function getApiBase() {
        const cfg = window.__CONFIG_JS__;
        const prefix = cfg && typeof cfg.path_prefix === "string" ? cfg.path_prefix.replace(/\/+$/, "") : "";
        return `${prefix}/api`;
    }

    const queryParams = new URLSearchParams(location.search);
    const hostId = queryParams.get("hostId");
    let probingHop1 = false;

    async function probePcToVps() {
        if (probingHop1 || !hostId) return;
        probingHop1 = true;
        try {
            const signal = typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function"
                ? AbortSignal.timeout(3000)
                : undefined;
            const apiBase = getApiBase();
            const t0 = performance.now();
            const authResp = await fetch(`${apiBase}/authenticate`, {
                method: "GET",
                credentials: "include",
                cache: "no-store",
                signal,
            });
            const t1 = performance.now();
            if (!authResp.ok) return;

            const t2 = performance.now();
            const hostResp = await fetch(`${apiBase}/host?host_id=${encodeURIComponent(hostId)}`, {
                method: "GET",
                credentials: "include",
                cache: "no-store",
                signal,
            });
            const t3 = performance.now();
            if (!hostResp.ok) return;

            const clientToVpsMs = t1 - t0;
            const fullHttpMs = t3 - t2;
            const rawPcToVps = Math.max(0, fullHttpMs - clientToVpsMs);

            state.fullHttpMs = state.fullHttpMs === null
                ? fullHttpMs
                : state.fullHttpMs * 0.65 + fullHttpMs * 0.35;

            if (!wtActive) {
                state.pcToVpsMs = state.pcToVpsMs === null
                    ? rawPcToVps
                    : state.pcToVpsMs * 0.65 + rawPcToVps * 0.35;
            }
        } catch {
            // Ignore transient fetch errors
        } finally {
            probingHop1 = false;
        }
    }

    // --- 6. HUD UI ---
    function fmt(val, digits, suffix) {
        if (val === null || !Number.isFinite(val)) return "--";
        return `${val.toFixed(digits)}${suffix || ""}`;
    }

    function computeTotals() {
        const hasWebRtc = state.vpsToClientMs !== null;
        let totalPathMs = null;

        if (hasWebRtc) {
            totalPathMs = state.vpsToClientMs + (state.pcToVpsMs !== null ? state.pcToVpsMs : 0);
        } else if (state.fullHttpMs !== null) {
            totalPathMs = state.fullHttpMs;
        }

        let e2eMs = null;
        if (totalPathMs !== null) {
            e2eMs = (totalPathMs / 2) + (state.decodeMs || 0) + (state.jitterBufMs || 0);
        }

        return { totalPathMs, e2eMs, hasWebRtc };
    }

    function buildHud() {
        if (document.getElementById("custom-hud")) return null;

        const hud = document.createElement("div");
        hud.id = "custom-hud";

        const isHidden = safeGetStorage(HUD_HIDDEN_KEY) === "1";
        const isExpanded = safeGetStorage(HUD_EXPANDED_KEY) === "1";
        if (isHidden) hud.classList.add("hud-hidden");
        if (isExpanded) hud.classList.add("hud-expanded");

        hud.innerHTML = `
            <div class="c-hud-bar">
                <span class="c-hud-dot" id="c-hud-dot"></span>
                <span class="c-hud-summary" id="c-hud-summary">Đang đo mạng...</span>
                <button type="button" class="c-hud-btn" id="c-hud-expand" title="Chi tiết 2 chặng">${isExpanded ? "▴" : "▾"}</button>
                <button type="button" class="c-hud-btn" id="c-hud-hide" title="Ẩn HUD (F8)">✕</button>
            </div>
            <div class="c-hud-details">
                <div class="c-hud-row"><span class="c-hud-k">Tổng quãng đường (PC↔Máy)</span><span class="c-hud-v accent" id="c-hud-total">--</span></div>
                <div class="c-hud-row"><span class="c-hud-k">Chặng 1 (PC nhà ↔ VPS)</span><span class="c-hud-v" id="c-hud-hop1">--</span></div>
                <div class="c-hud-row"><span class="c-hud-k">Chặng 2 (VPS ↔ Máy)</span><span class="c-hud-v" id="c-hud-hop2">--</span></div>
                <div class="c-hud-row"><span class="c-hud-k">Giao thức</span><span class="c-hud-v" id="c-hud-proto">--</span></div>
                <div class="c-hud-row"><span class="c-hud-k">Độ trễ hình (E2E)</span><span class="c-hud-v" id="c-hud-e2e">--</span></div>
                <div class="c-hud-row"><span class="c-hud-k">Giải mã / Jitter buf</span><span class="c-hud-v" id="c-hud-dec">--</span></div>
                <div class="c-hud-row"><span class="c-hud-k">Tốc độ / Khung hình</span><span class="c-hud-v" id="c-hud-net">--</span></div>
                <div class="c-hud-row"><span class="c-hud-k">Hình ảnh / Mất gói</span><span class="c-hud-v" id="c-hud-vid">--</span></div>
                <div class="c-hud-foot">F8: ẩn/hiện · Ctrl+Shift+I: Fullscreen</div>
            </div>
        `;

        const stopEvent = (e) => {
            e.stopPropagation();
        };
        ["mousedown", "mouseup", "mousemove", "click", "dblclick", "auxclick", "wheel", "contextmenu", "touchstart", "touchend", "touchmove", "touchcancel"].forEach((ev) => {
            hud.addEventListener(ev, stopEvent);
        });

        const expandBtn = hud.querySelector("#c-hud-expand");
        const hideBtn = hud.querySelector("#c-hud-hide");

        expandBtn.addEventListener("click", (e) => {
            e.preventDefault();
            e.stopPropagation();
            const expanded = hud.classList.toggle("hud-expanded");
            expandBtn.textContent = expanded ? "▴" : "▾";
            safeSetStorage(HUD_EXPANDED_KEY, expanded ? "1" : "0");
        });

        hideBtn.addEventListener("click", (e) => {
            e.preventDefault();
            e.stopPropagation();
            hud.classList.add("hud-hidden");
            safeSetStorage(HUD_HIDDEN_KEY, "1");
        });

        document.body.appendChild(hud);
        return hud;
    }

    function renderHud() {
        const hud = document.getElementById("custom-hud") || buildHud();
        if (!hud) return;

        const dot = hud.querySelector("#c-hud-dot");
        const summary = hud.querySelector("#c-hud-summary");
        const { totalPathMs, e2eMs, hasWebRtc } = computeTotals();

        dot.classList.remove("good", "warn", "bad");
        if (totalPathMs !== null) {
            if (totalPathMs < 25) dot.classList.add("good");
            else if (totalPathMs < 55) dot.classList.add("warn");
            else dot.classList.add("bad");
        }

        const totalStr = totalPathMs !== null ? `${Math.round(totalPathMs)} ms` : "-- ms";
        const fpsStr = state.fps !== null ? `${Math.round(state.fps)} FPS` : "-- FPS";
        const mbpsStr = state.bitrateMbps !== null ? `${state.bitrateMbps.toFixed(1)} Mbps` : "-- Mbps";
        const lossStr = state.lossPct !== null ? `${state.lossPct.toFixed(1)}%` : "--%";

        summary.textContent = `Tổng: ${totalStr} | ${fpsStr} | ${mbpsStr} | Mất: ${lossStr}`;

        hud.querySelector("#c-hud-total").textContent = `${fmt(totalPathMs, 1, " ms")}${hasWebRtc ? "" : " (HTTP)"}`;
        hud.querySelector("#c-hud-hop1").textContent = fmt(state.pcToVpsMs, 1, " ms");
        hud.querySelector("#c-hud-hop2").textContent = hasWebRtc ? fmt(state.vpsToClientMs, 1, " ms") : state.transport;
        hud.querySelector("#c-hud-proto").textContent = state.transport;
        hud.querySelector("#c-hud-e2e").textContent = fmt(e2eMs, 1, " ms");
        hud.querySelector("#c-hud-dec").textContent = `${fmt(state.decodeMs, 1, "ms")} / ${fmt(state.jitterBufMs, 1, "ms")}`;
        hud.querySelector("#c-hud-net").textContent = `${mbpsStr} · ${fpsStr}`;
        hud.querySelector("#c-hud-vid").textContent = `${state.resolution || "--"} ${state.codec || ""} · ${lossStr}`.trim();
    }

    // --- 7. Hotkey F8 & Blender Middle-Click Auto-Scroll Fix ---
    function isInUiOverlay(target) {
        if (!(target instanceof Element)) return false;
        return Boolean(target.closest("#custom-hud, #sidebar-root, #modal-overlay, #context-menu"));
    }

    window.addEventListener("auxclick", (event) => {
        if (event.button === 1 && !isInUiOverlay(event.target)) {
            event.preventDefault();
        }
    }, { capture: true, passive: false });

    window.addEventListener("keydown", (event) => {
        if (event.code === "F8") {
            event.preventDefault();
            event.stopPropagation();
            if (!event.repeat) {
                const hud = document.getElementById("custom-hud") || buildHud();
                if (hud) {
                    const hidden = hud.classList.toggle("hud-hidden");
                    safeSetStorage(HUD_HIDDEN_KEY, hidden ? "1" : "0");
                }
            }
        }
    }, { capture: true });

    function pinCustomThemeLast() {
        const head = document.head;
        if (!head) return;
        let moving = false;
        let observer = null;
        const moveLast = () => {
            if (moving) return;
            moving = true;
            try {
                const link = head.querySelector('link[href*="custom-theme.css"]');
                if (link && head.lastElementChild !== link) {
                    head.appendChild(link);
                }
            } finally {
                if (observer) observer.takeRecords();
                moving = false;
            }
        };
        moveLast();
        observer = new MutationObserver(moveLast);
        observer.observe(head, { childList: true });
    }

    function start() {
        pinCustomThemeLast();
        buildHud();
        renderHud();
        probePcToVps();
        setInterval(async () => {
            await sampleStats();
            renderHud();
        }, 500);
        setInterval(probePcToVps, 4000);
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", start);
    } else {
        start();
    }
})();
