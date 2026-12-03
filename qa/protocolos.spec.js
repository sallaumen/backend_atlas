import { expect, test } from "playwright/test";

const compare = "/labs/mensageria/comparar";

async function playback(page, running) {
  const button = page.locator(".phx-connected #cap-play");
  await expect(button).toBeVisible();
  if ((await button.getAttribute("aria-pressed")) !== String(running)) await button.click();
  await expect(button).toHaveAttribute("aria-pressed", String(running));
}

test("perder um canal e eleger outro broker conserva a fonte e o roteiro guiado", async ({ page }) => {
  await page.goto(compare);
  await playback(page, false);
  await page.locator("#next").click();
  const cursor = page.locator("#history-seek");
  await expect(cursor).toBeVisible();
  const position = await cursor.inputValue();
  const published = page.locator("#cap-published");
  const before = await published.textContent();
  await page.locator("#ab-live-tab").focus();
  await page.keyboard.press("Enter");
  const left = page.locator("#ab-live-a");
  const right = page.locator("#ab-live-b");
  await expect(left).toHaveAttribute("data-service", "rabbitmq");
  await expect(right).toHaveAttribute("data-service", "kafka");
  await expect(published).toHaveText(before);
  await expect(page.locator("#cap-play")).toHaveCount(1);

  await playback(page, true);
  await expect.poll(async () => Number(await left.locator("[data-reading=unacked]").innerText())).toBeGreaterThan(0);
  await playback(page, false);
  const close = page.locator("#ab-live-a-channel-1-off");
  await close.focus();
  await page.keyboard.press("Enter");
  await expect(close).toHaveAttribute("aria-pressed", "true");
  await expect(close).toHaveText("Fechado");
  await page.keyboard.press("Space");
  await expect(left.locator("h3")).toHaveText("Consumidor desconectado");
  await expect(right.locator("h3")).toHaveText("Partições disponíveis");
  await page.locator("#ab-live-b-broker-1-off").click();
  await expect(right.locator("h3")).toHaveText("Cluster com broker desligado");
  await expect(right.locator("[data-reading=leaders]")).toHaveText("2/2");
  await expect(right.locator(".ab-live-resource").filter({ hasText: "Broker B2" })).toContainText("Líder de P0, P1");
  await expect(left.locator("h3")).toHaveText("Consumidor desconectado");
  await playback(page, true);
  await expect.poll(async () => Number(await left.locator("[data-detail=redelivered]").innerText())).toBeGreaterThan(0);
  await playback(page, false);
  await expect(page.locator("#ab-live-batch")).toHaveText(/M\d+ – M\d+/);
  await page.getByRole("navigation", {name: "Estudo A/B"}).getByRole("link", {name:"Roteiro"}).click();
  await expect(cursor).toHaveValue(position);
  await page.locator("#ab-live-tab").click();
  await expect(close).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("#ab-live-b-broker-1-off")).toHaveAttribute("aria-pressed", "true");
  await page.locator("#ab-live-b-open").click();
  await expect(page).toHaveURL(/servico=kafka#cap-kafka-map$/);
  await expect(page.locator("#cap-toggle-broker-1")).toContainText("Religar");
});

test("trocar posições conserva os recursos e distingue a sonda SQS das notificações Redis", async ({ page }) => {
  await page.goto(compare + "?tab=protocolos&a=sqs&b=redis");
  await playback(page, false);
  const a = page.locator("#ab-live-a-profile");
  const b = page.locator("#ab-live-b-profile");
  await expect(a).toHaveValue("sqs");
  await expect(b).toHaveValue("redis");
  await page.locator("#ab-live-a-policy-off").click();
  await expect(page.locator("#ab-live-a-status")).toHaveText("Entrega SNS sem permissão");
  await page.locator("#ab-live-b-client-1-off").click();
  await expect(page.locator("#ab-live-b-status")).toHaveText("Assinante desconectado");
  await a.selectOption("redis");
  await expect(b).toHaveValue("sqs");
  await expect(page).toHaveURL(/tab=protocolos&a=redis&b=sqs$/);
  await expect(page.locator("#ab-live-a-client-1-off")).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("#ab-live-b-policy-off")).toHaveAttribute("aria-pressed", "true");
  await playback(page, true);
  const dlq = page.locator("#ab-live-b [data-detail=sns_dlq]");
  await expect.poll(async () => Number(await dlq.textContent()), {timeout:12000}).toBeGreaterThan(0);
  await playback(page, false);
  await expect(page.locator("#ab-live-b .ab-live-status p")).toContainText(/Somente M\d+/);
  await expect(page.locator("#ab-live-b .ab-live-measures")).not.toContainText("/s");
  await expect(page.locator("#ab-live-b .ab-live-details")).toContainText("amostras acumuladas");
  await b.selectOption("mongo");
  await expect(page.locator("#ab-live-b-cursor-1-off")).toBeVisible();
  await page.locator("#ab-live-b-cursor-1-off").click();
  await expect(page.locator("#ab-live-b [data-reading=live]")).toHaveText("1/2");
  const before = await page.locator("#cap-published").textContent();
  await page.reload();
  await expect(page.locator(".phx-connected #ab-live-b-profile")).toHaveValue("mongo");
  await expect(page.locator("#ab-live-a-client-1-off")).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("#ab-live-b-cursor-1-off")).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("#cap-published")).toHaveText(before);
});

test.describe("tela estreita", () => {
  test.use({ viewport: { width: 390, height: 844 }, hasTouch: true, reducedMotion: "reduce" });

  test("o salto por teclado leva ao segundo protocolo e à escolha do perfil", async ({ page }) => {
    await page.goto(compare + "?tab=protocolos");
    await playback(page, false);
    const jump = page.getByRole("navigation", {name: "Ir para uma bancada"}).getByRole("link", {name: /Kafka/});
    await jump.focus();
    await page.keyboard.press("Enter");
    await expect(page.locator("#ab-live-b")).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(page.locator("#ab-live-b-profile")).toBeFocused();
    await expect(page.locator("#ab-live-b-broker-1-on")).toHaveText("Ligado");
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  });
});
