import { expect, test } from "playwright/test";

test("o assinante retirado conserva descartes, gerações e amostras datadas", async ({ page }) => {
  await page.goto("/labs/mensageria/capacidade?servico=redis");
  const lab = page.locator(".phx-connected #live-redis");
  const client = lab.locator("#redis-client-2");
  const playback = page.locator("#cap-play");
  await client.locator("#redis-mode-2").selectOption("both");
  await expect.poll(async () => Number(await client.locator('[data-k="pending"]').innerText())).toBeGreaterThan(0);
  await playback.click();
  await expect(playback).toHaveAttribute("aria-pressed", "false");
  const discarded = await client.locator('[data-k="pending"]').innerText();
  const handled = await client.locator('[data-k="handled"]').innerText();
  const before = await lab.locator(".redis-wire ul").innerText();

  await page.locator("#cap-workers").selectOption("1");
  await expect(lab.locator("#redis-retired-2")).toContainText(discarded + " descartadas no total");
  await expect(client).toHaveCount(0);
  await page.locator("#cap-workers").selectOption("2");
  await expect(client).toContainText("Geração 2");
  await expect(client.locator("#redis-mode-2")).toHaveValue("both");
  await expect(client.locator('[data-k="pending"]')).toHaveText("0");
  await expect(client.locator('[data-k="discarded"]')).toHaveText(discarded);
  await expect(client.locator('[data-k="handled"]')).toHaveText(handled);
  await expect(lab.locator(".redis-wire ul")).toHaveText(before, { useInnerText: true });
  await expect(lab.locator(".redis-time").first()).toHaveText(/t = \d+ s/);

  await page.reload();
  await expect(client).toContainText("Geração 2");
  await expect(client.locator('[data-k="discarded"]')).toHaveText(discarded);
});

test("o socket parado fecha a sonda e a fila do handler continua local com a rede livre", async ({page}) => {
  await page.goto("/labs/mensageria/capacidade?servico=redis&ensaio=socket-lento#redis-socket");
  const probe = page.locator(".phx-connected #redis-socket");
  await expect(probe.locator("#rs-rate")).toHaveValue("0");
  await expect(probe.locator("#rs-status")).toContainText("16 KiB",{timeout:10000});
  await expect(probe.locator("#rs-status")).toContainText("M016");
  await expect(probe.locator("#rs-status")).toHaveAttribute("data-failed","true");
  await expect(page.locator("#redis-client-2 header")).toContainText("Conectado");
  await probe.locator("#rs-rate").selectOption("unlimited");
  await probe.locator("#rs-reconnect").click();
  await expect(probe.locator("#rs-status")).toHaveAttribute("data-failed","false");
  await expect.poll(async()=>parseInt(await probe.locator("#rs-client").innerText(),10)).toBeGreaterThan(0);
  await expect(probe.locator("#rs-server")).toHaveText("0KiB");
  await expect(probe.locator("#rs-transfer")).toHaveText("6KiB/s");
});
