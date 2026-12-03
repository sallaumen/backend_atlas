// Run a single isolated study session across all seven rooms for a chosen period.
import { chromium } from "playwright";
import { setTimeout as delay } from "node:timers/promises";

const origin = process.env.ATLAS_URL || "http://127.0.0.1:4127";
const minutes = Number(process.env.ATLAS_SOAK_MINUTES || 120);
const deadline = Date.now() + minutes * 60_000;
if (!Number.isFinite(minutes) || minutes <= 0) throw new Error("ATLAS_SOAK_MINUTES deve ser positivo.");

const root = "/labs/mensageria";
const rooms = [
  ["Vazão", root + "/capacidade?servico=kafka&historico=variacao"],
  ["Falhas", root + "?servico=rabbitmq"],
  ["Distribuição", root + "/distribuicao?profile=kafka&mode=shared&partitions=3"],
  ["Comparar A/B", root + "/comparar"],
  ["Linha do tempo", root + "/comparar?tab=timeline"],
  ["Guia", root + "/comparar?tab=guide"],
  ["Caderno", "/caderno.html"],
];

const browser = await chromium.launch();
const page = await browser.newPage({viewport: {width: 1366, height: 768}, reducedMotion: "reduce"});
const mark = record => console.log(JSON.stringify({time: new Date().toISOString(), ...record}));
let errors = 0;
const problem = message => { errors++; mark({error: String(message)}); };
page.on("pageerror", error => problem(error.message));
let previous = null;
let samples = 0;
let active = -1;
const started = Date.now();
try {
  while (Date.now() < deadline) {
    const index = Math.floor((Date.now() - started) / 300_000) % rooms.length;
    const [room, url] = rooms[index];
    try {
      if (active !== index) {
        await page.goto(origin + url, { waitUntil: "domcontentloaded" });
        active = index;
      }
      const surface = room === "Caderno" ? page.frameLocator("#caderno-monitor") : page;
      const transport = surface.locator(".phx-connected #cap-play");
      await transport.waitFor({timeout: 12_000});
      const sample = await surface.locator("#cap-panel").evaluate(panel => ({
        second: Number(panel.querySelector("#cap-second").textContent),
        published: Number(panel.querySelector("#cap-published").textContent),
        playing: panel.querySelector("#cap-play").getAttribute("aria-pressed") === "true",
      }));
      if (!sample.playing || !Number.isSafeInteger(sample.second) || sample.published !== 10 * sample.second) {
        problem("Leitura divergente da fonte configurada a 10 IDs/s em " + room);
      }
      if (previous && sample.second <= previous.second && Date.now() - previous.at > 4000) {
        problem("Relógio sem avanço em " + room);
      }
      previous = {...sample, at: Date.now()};
      mark({room, ...sample});
      samples++;
    } catch (error) {
      problem(error.message);
      active = -1;
    }
    await delay(Math.max(0, Math.min(45_000, deadline - Date.now())));
  }
} finally {
  await browser.close();
  mark({samples, errors, elapsedSeconds: Math.round((Date.now() - started)/1000)});
}
if (errors || !samples) process.exitCode = 1;
