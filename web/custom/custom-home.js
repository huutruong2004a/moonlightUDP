(() => {
    "use strict";

    const SETTINGS_KEY = "mlSettings";
    const THEME_KEY = "cTheme";

    function getPhysicalLandscapeSize() {
        const dpr = Math.max(1, window.devicePixelRatio || 1);
        const w0 = Math.round((window.screen && window.screen.width ? window.screen.width : 1920) * dpr);
        const h0 = Math.round((window.screen && window.screen.height ? window.screen.height : 1080) * dpr);
        let width = Math.max(w0, h0);
        let height = Math.min(w0, h0);
        width = Math.min(2560, Math.max(1920, width));
        height = Math.min(1440, Math.max(1080, height));
        width -= width % 2;
        height -= height % 2;
        return { width, height };
    }

    const LANG_MIGRATED_KEY = "cLangMigratedVi";

    function ensureSharpDefaults() {
        try {
            const raw = localStorage.getItem(SETTINGS_KEY);
            if (!raw) {
                localStorage.setItem(SETTINGS_KEY, JSON.stringify({
                    fps: 60,
                    bitrate: 25000,
                    videoSize: "1080p",
                    videoCodec: "h264",
                    canvasRenderer: false,
                    canvasVsync: false,
                    dataTransport: "auto"
                }));
                localStorage.setItem(LANG_MIGRATED_KEY, "1");
                return;
            }
            if (!localStorage.getItem(LANG_MIGRATED_KEY)) {
                const parsed = JSON.parse(raw);
                if (parsed && typeof parsed === "object") {
                    if (!parsed.language || parsed.language === "en") {
                        parsed.language = "vi";
                    }
                    if (parsed.dataTransport === "webrtc") {
                        parsed.dataTransport = "auto";
                    }
                    localStorage.setItem(SETTINGS_KEY, JSON.stringify(parsed));
                }
                localStorage.setItem(LANG_MIGRATED_KEY, "1");
            }
        } catch {
            // ignore
        }
    }

    const PRESETS = [
        {
            id: "fps",
            label: "FPS 120Hz · 25 Mbps (QUIC)",
            toast: "Đã bật cấu hình FPS: 1080p, 120Hz, 25 Mbps, H.264, Tự động (ưu tiên WebTransport QUIC), chuột khóa Raw",
            patch: {
                fps: 120,
                bitrate: 25000,
                videoSize: "1080p",
                videoCodec: "h264",
                canvasRenderer: false,
                canvasVsync: false,
                dataTransport: "auto",
                mouseMode: "relative",
                enterFullscreenOnStreamStart: true,
                toggleFullscreenWithKeybind: true
            }
        },
        {
            id: "blender",
            label: "Blender Nét · 30 Mbps (QUIC)",
            toast: "Đã bật cấu hình Blender: độ phân giải pixel thật (tới 2K), 60Hz, 30 Mbps H.265 Tự động (WebTransport QUIC)",
            getPatch: () => ({
                fps: 60,
                bitrate: 30000,
                videoSize: "custom",
                videoSizeCustom: getPhysicalLandscapeSize(),
                videoCodec: "h265",
                canvasRenderer: false,
                canvasVsync: false,
                dataTransport: "auto",
                mouseMode: "follow",
                enterFullscreenOnStreamStart: true,
                toggleFullscreenWithKeybind: true
            })
        },
        {
            id: "mobile",
            label: "Mạng 4G / Điện thoại (60Hz · 15 Mbps)",
            toast: "Đã bật cấu hình 4G: 1080p sắc nét, 60Hz, 15 Mbps, H.265, Tự động (QUIC / WebRTC)",
            patch: {
                fps: 60,
                bitrate: 15000,
                videoSize: "1080p",
                videoCodec: "h265",
                canvasRenderer: false,
                canvasVsync: false,
                dataTransport: "auto",
                mouseMode: "follow"
            }
        }
    ];

    function getTheme() {
        try {
            return localStorage.getItem(THEME_KEY) === "light" ? "light" : "dark";
        } catch {
            return "dark";
        }
    }

    function applyTheme(theme) {
        const normalized = theme === "light" ? "light" : "dark";
        document.documentElement.dataset.theme = normalized;
        try {
            localStorage.setItem(THEME_KEY, normalized);
        } catch {
            // ignore storage errors
        }
        const btn = document.getElementById("c-theme-toggle");
        if (btn) {
            btn.textContent = normalized === "light" ? "🌙 Tối" : "☀ Sáng";
        }
    }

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

    function readSettings() {
        try {
            const raw = localStorage.getItem(SETTINGS_KEY);
            if (!raw) return {};
            const parsed = JSON.parse(raw);
            return parsed && typeof parsed === "object" ? parsed : {};
        } catch {
            return {};
        }
    }

    function writeSettings(patch) {
        const current = readSettings();
        const next = Object.assign({}, current, patch);
        try {
            localStorage.setItem(SETTINGS_KEY, JSON.stringify(next));
            window.dispatchEvent(new CustomEvent("ml-external-settings-update", { detail: next }));
        } catch {
            // ignore storage errors
        }
        return next;
    }

    function matchesPreset(settings, preset) {
        const p = typeof preset.getPatch === "function" ? preset.getPatch() : preset.patch;
        return (
            settings.fps === p.fps &&
            settings.bitrate === p.bitrate &&
            settings.videoCodec === p.videoCodec &&
            settings.videoSize === p.videoSize &&
            settings.mouseMode === p.mouseMode
        );
    }

    let toastTimer = null;
    function showToast(message) {
        let toast = document.getElementById("custom-toast");
        if (!toast) {
            toast = document.createElement("div");
            toast.id = "custom-toast";
            document.body.appendChild(toast);
        }
        toast.textContent = message;
        toast.classList.add("show");
        if (toastTimer) clearTimeout(toastTimer);
        toastTimer = setTimeout(() => {
            toast.classList.remove("show");
        }, 2800);
    }

    function updateActiveButtons(container) {
        const settings = readSettings();
        const buttons = container.querySelectorAll(".c-preset-btn");
        buttons.forEach((btn) => {
            const id = btn.getAttribute("data-preset-id");
            const preset = PRESETS.find((item) => item.id === id);
            if (preset && matchesPreset(settings, preset)) {
                btn.classList.add("preset-active");
            } else {
                btn.classList.remove("preset-active");
            }
        });
    }

    function createPresetBar() {
        const existing = document.getElementById("custom-preset-bar");
        if (existing) return existing;

        const bar = document.createElement("div");
        bar.id = "custom-preset-bar";

        const label = document.createElement("span");
        label.className = "c-preset-label";
        label.textContent = "Cấu hình nhanh:";
        bar.appendChild(label);

        const group = document.createElement("div");
        group.className = "c-preset-group";

        for (const preset of PRESETS) {
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = "c-preset-btn";
            btn.setAttribute("data-preset-id", preset.id);
            btn.textContent = preset.label;
            btn.addEventListener("click", () => {
                const p = typeof preset.getPatch === "function" ? preset.getPatch() : preset.patch;
                writeSettings(p);
                updateActiveButtons(bar);
                showToast(preset.toast);
            });
            group.appendChild(btn);
        }
        bar.appendChild(group);

        const hint = document.createElement("span");
        hint.className = "c-preset-hint";
        hint.textContent = "Khi stream: F8 ẩn/hiện HUD · Ctrl+Shift+I Fullscreen";
        bar.appendChild(hint);

        return bar;
    }

    function ensureThemeToggle() {
        const actions = document.querySelector(".top-line-actions");
        if (!actions) return;

        let toggle = document.getElementById("c-theme-toggle");
        if (!toggle) {
            toggle = document.createElement("button");
            toggle.type = "button";
            toggle.id = "c-theme-toggle";
            toggle.title = "Đổi giao diện Sáng / Tối";
            toggle.addEventListener("click", () => {
                const next = getTheme() === "light" ? "dark" : "light";
                applyTheme(next);
            });
        }
        const desiredText = getTheme() === "light" ? "🌙 Tối" : "☀ Sáng";
        if (toggle.textContent !== desiredText) {
            toggle.textContent = desiredText;
        }

        // Because .top-line-actions uses flex-direction: row-reverse, firstChild appears rightmost
        if (actions.firstElementChild !== toggle) {
            actions.prepend(toggle);
        }
    }

    function polishButtons() {
        const s = readSettings();
        if (s.language && s.language !== "vi") {
            return;
        }
        const tips = [
            [".host-add", "Thêm máy chủ (Host)"],
            [".open-settings", "Cài đặt stream"],
            [".admin-button", "Quản trị người dùng"],
            [".logout-button", "Đăng xuất"],
            [".login-button", "Đăng nhập"],
            [".user-button", "Tài khoản người dùng"]
        ];
        for (const [sel, tip] of tips) {
            const el = document.querySelector(sel);
            if (el && el.getAttribute("title") !== tip) {
                el.setAttribute("title", tip);
            }
        }

        const backBtn = document.querySelector('.actions-list .button-fit-content[data-variant="back-button"]');
        if (backBtn && backBtn.textContent.trim() === "Quay lại") {
            backBtn.textContent = "← Quay lại";
        }
    }

    function isAdminOrSettings() {
        if (location.pathname.endsWith("admin.html")) return true;
        if (document.querySelector(".settings, .admin-panel-users, .admin-panel-roles")) return true;
        return false;
    }

    function syncLayout() {
        ensureThemeToggle();
        polishButtons();

        const root = document.getElementById("root");
        if (!root) return;

        const existingBar = document.getElementById("custom-preset-bar");
        if (isAdminOrSettings()) {
            if (existingBar) existingBar.style.display = "none";
            return;
        }

        const topLine = root.querySelector(".top-line");
        if (!topLine || !topLine.parentElement) return;

        const bar = existingBar || createPresetBar();
        bar.style.display = "flex";
        if (topLine.nextElementSibling !== bar) {
            topLine.insertAdjacentElement("afterend", bar);
        }
        updateActiveButtons(bar);
    }

    function init() {
        pinCustomThemeLast();

        const root = document.getElementById("root");
        let obs = null;
        let syncing = false;
        let rafPending = false;

        const runSync = () => {
            if (syncing) return;
            syncing = true;
            try {
                syncLayout();
            } finally {
                if (obs) obs.takeRecords();
                syncing = false;
            }
        };

        const scheduleSync = () => {
            if (rafPending) return;
            rafPending = true;
            requestAnimationFrame(() => {
                rafPending = false;
                runSync();
            });
        };

        runSync();
        if (root) {
            obs = new MutationObserver(scheduleSync);
            obs.observe(root, { childList: true, subtree: true });
        }
    }

    ensureSharpDefaults();
    applyTheme(getTheme());
    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", init);
    } else {
        init();
    }
})();
