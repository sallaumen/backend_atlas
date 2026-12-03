import { expect, test } from "playwright/test";

const capacity = "/labs/mensageria/capacidade?servico=kafka";
const roomKey = "backend-atlas:capacidade:v1";

async function monitorTransport(page) {
  let interrupted = false;
  let current;
  const close = { code: 4001, reason: "Ensaio de transporte" };

  await page.routeWebSocket(/\/live\/websocket(?:\?|$)/, async socket => {
    if (interrupted) {
      await socket.close(close);
    } else {
      current = { socket, server: socket.connectToServer() };
    }
  });

  return {
    async cut() {
      interrupted = true;
      await current.server.close(close);
      await current.socket.close(close);
    },
    restore() { interrupted = false; },
  };
}

const second = scope => scope.locator("#cap-second").innerText().then(Number);
const room = page => page.evaluate(key => sessionStorage.getItem(key), roomKey);

test("perder o WebSocket congela só a tela e reconectar retoma a mesma sala", async ({ page, context }) => {
  const link = await monitorTransport(page);
  await page.goto(capacity);
  const play = page.locator(".phx-connected #cap-play");
  const notice = page.locator("#atlas-connection-notice");
  const broker = page.locator("#cap-toggle-broker-1");
  await play.click();
  await expect(play).toHaveAttribute("aria-pressed", "false");
  await expect(notice).toBeHidden();
  await broker.click();
  await expect(broker).toHaveAccessibleName("Religar broker 1");
  await expect(notice).toBeHidden();
  await play.click();
  await expect(play).toHaveAttribute("aria-pressed", "true");
  await expect.poll(() => room(page)).not.toBeNull();

  const key = await room(page);
  const witness = await context.newPage();
  await witness.addInitScript(({ name, value }) => sessionStorage.setItem(name, value), {name: roomKey, value: key});
  await witness.goto(capacity);
  await expect(witness.locator(".phx-connected #cap-toggle-broker-1")).toHaveAccessibleName("Religar broker 1");

  await link.cut();
  await expect(notice).toBeVisible();
  await expect(page.getByRole("status").filter({has: notice})).toContainText("Os números desta tela estão congelados");
  const frozen = await second(page);
  await expect.poll(() => second(witness)).toBeGreaterThan(frozen + 1);
  await expect(page.locator("#cap-second")).toHaveText(String(frozen));
  await expect(witness.locator("#atlas-connection-notice")).toBeHidden();

  link.restore();
  await expect(notice).toBeHidden({timeout: 15000});
  await expect(play).toHaveAttribute("aria-pressed", "true");
  await expect(broker).toHaveAccessibleName("Religar broker 1");
  await expect.poll(() => second(page)).toBeGreaterThan(frozen + 1);
  expect(await room(page)).toBe(key);
  await witness.close();
});

test("o aviso cabe no monitor do Caderno em uma tela de 390 px", async ({ page }) => {
  await page.setViewportSize({width: 390, height: 780});
  const link = await monitorTransport(page);
  await page.goto("/caderno.html");
  const frame = page.frameLocator("#caderno-monitor");
  const notice = frame.locator("#atlas-connection-notice");
  await expect(frame.locator(".phx-connected #cap-play")).toBeVisible();
  const iframe = page.locator("#caderno-monitor");
  const height = () => iframe.evaluate(el => el.getBoundingClientRect().height);
  const surface = frame.locator("#atlas-live-surface");
  await surface.evaluate(el => el.ownerDocument.fonts.ready.then(() => true));
  const fitError = async () => Math.abs(await height() - await surface.evaluate(el => el.getBoundingClientRect().height));
  await expect.poll(fitError).toBeLessThanOrEqual(1);
  const connected = await height();

  await link.cut();
  await expect(notice).toBeVisible();
  const box = await notice.boundingBox();
  expect(box.width).toBeLessThanOrEqual(390);
  await expect.poll(height).toBeGreaterThanOrEqual(connected + box.height - 1);
  const contained = await notice.evaluate(el =>
    el.scrollWidth <= el.clientWidth && el.getBoundingClientRect().bottom <= window.innerHeight);
  expect(contained).toBe(true);

  link.restore();
  await expect(notice).toBeHidden({timeout: 15000});
  await expect(frame.locator(".phx-connected #cap-play")).toBeVisible();
  await expect.poll(fitError).toBeLessThanOrEqual(1);
  await expect.poll(height).toBeLessThan(connected + box.height - 1);
});
