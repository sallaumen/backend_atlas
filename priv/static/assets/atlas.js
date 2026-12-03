import { Socket } from "/vendor/phoenix/phoenix.mjs";
import { LiveSocket } from "/vendor/live/phoenix_live_view.esm.js";

const journalKey = "backend-atlas:messaging:v1";
const capacityKey = "backend-atlas:capacidade:v1";
const flowKey = "backend-atlas:mesa:v1";
const preferencesKey = "backend-atlas:controls:v1";
const csrfToken = document.querySelector('meta[name="csrf-token"]').content;

function readTab(key) {
  try {
    return JSON.parse(sessionStorage.getItem(key));
  } catch {
    return null;
  }
}

function writeTab(key, value) {
  try {
    sessionStorage.setItem(key, JSON.stringify(value));
  } catch {
    // Um navegador sem sessionStorage ainda pode operar a bancada conectada.
  }
}

window.addEventListener("phx:atlas:session", ({ detail }) => writeTab(journalKey, detail.snapshot));
window.addEventListener("phx:atlas:preferences", ({ detail }) => writeTab(preferencesKey, detail));

window.addEventListener("phx:atlas:mesa", ({ detail }) => writeTab(flowKey, detail.key));

window.addEventListener("phx:atlas:capacity", ({ detail }) => writeTab(capacityKey, detail.key));

const PlaybackKeys = {
  mounted() {
    this.onKey = (event) => {
      if (this.el.dataset.playback !== "guided" || event.defaultPrevented || event.repeat ||
          event.metaKey || event.altKey || event.ctrlKey || event.shiftKey ||
          event.target.closest?.("input, textarea, select, button, a, summary, [contenteditable=true]")) return;

      const command = { " ": "play", ArrowRight: "next", ArrowLeft: "previous" }[event.key];
      if (command) {
        event.preventDefault();
        this.pushEvent(command);
      }
    };
    window.addEventListener("keydown", this.onKey);
  },
  destroyed() {
    window.removeEventListener("keydown", this.onKey);
  },
};

const MatrixFocus = {
  mounted() {
    this.lens = this.el.dataset.lens;
    this.focusRequested = false;
    this.onLensClick = event => {
      if (event.button === 0 && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey &&
          event.target.closest("#cap-to-protocols, #cap-to-reference")) {
        this.focusRequested = true;
      }
    };
    this.el.addEventListener("click", this.onLensClick);
  },
  updated() {
    if (this.lens === this.el.dataset.lens) return;
    this.lens = this.el.dataset.lens;
    if (this.focusRequested) {
      const heading = this.el.querySelector("#cap-services h2");
      heading?.focus({preventScroll:true});
      if (heading && heading.getBoundingClientRect().bottom < 0) heading.scrollIntoView({block:"start"});
    }
    this.focusRequested = false;
  },
  destroyed() { this.el.removeEventListener("click", this.onLensClick); },
};

const ServiceSelection = {
  mounted() {
    this.select = event => {
      const choice = event.target.closest("a.cap-service-choice");
      if (!choice || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
      if (this.el.querySelector(".cap-mobile-chart")?.getClientRects().length) {
        const detail = document.getElementById("cap-inspecao");
        detail?.focus({preventScroll: true});
        detail?.scrollIntoView({block: "start"});
      }
    };
    this.el.addEventListener("click", this.select);
  },
  destroyed() { this.el.removeEventListener("click", this.select); },
};

const liveSocket = new LiveSocket("/live", Socket, {
  hooks: { PlaybackKeys, ServiceSelection, MatrixFocus },
  // Send journal and preferences in the join frame, outside the transport's URL.
  params: (viewElement) => viewElement
    ? { _csrf_token: csrfToken, atlas: readTab(journalKey), atlas_ui: readTab(preferencesKey), atlas_run: readTab(flowKey), capacity_key: readTab(capacityKey) }
    : { _csrf_token: csrfToken },
});
liveSocket.connect();

const monitor = document.getElementById("atlas-embedded-monitor");
if (monitor && window.parent !== window) {
  const surface = document.getElementById("atlas-live-surface") || monitor;
  new ResizeObserver(() => {
    window.parent.postMessage(
      { type: "atlas:monitor-size", height: Math.ceil(surface.getBoundingClientRect().height) },
      location.origin
    );
  }).observe(surface);
}
