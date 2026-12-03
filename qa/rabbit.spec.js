import { test, expect } from "playwright/test";

async function playback(control, running) {
  if ((await control.getAttribute("aria-pressed")) !== String(running)) await control.click();
  await expect(control).toHaveAttribute("aria-pressed", String(running));
}

test("RabbitMQ conserva o ID entre o efeito, a queda do canal e a confirmação da reentrega", async ({ page }) => {
  await page.goto("/labs/mensageria/capacidade?servico=rabbitmq");
  const traffic = page.locator(".phx-connected #cap-play");

  await playback(traffic, false);
  await page.locator("#cap-workers").selectOption("1");
  await page.locator("#cap-reset").click();
  await expect(page.locator("#cap-second")).toHaveText("0");

  const hold = page.locator("#rb-hold");
  await hold.click();
  await expect(hold).toHaveAttribute("aria-pressed", "true");
  await page.locator("#rb-dedup").click();
  await expect(page.locator("#rb-dedup")).toHaveAttribute("aria-checked", "true");
  await playback(traffic, true);
  const place = page.locator("#rb-track-place");
  await expect(place).toContainText(/M001.*aguardando o ACK/);
  await playback(traffic, false);

  const channel = page.locator("#rb-connection-1");
  await channel.click();
  await expect(place).toContainText(/M001.*pronta na fila/);
  await channel.click();
  await hold.click();
  await expect(hold).toHaveAttribute("aria-pressed", "false");

  await playback(traffic, true);
  await expect(place).toContainText(/M001.*percurso concluído/);
  const trace = page.locator("#rb-trace");
  await expect(trace).toContainText("Reentrega");
  await expect(trace).toContainText("Efeito suprimido");
  await expect(trace).toContainText("basic.ack");
  const delivery = trace.locator('[data-kind="deliver"]');
  const repeat = trace.locator('[data-kind="redeliver"]');
  await expect(delivery).toHaveAttribute("data-tag","1");
  await expect(repeat).toHaveAttribute("data-tag","1");
  await expect(delivery).toHaveAttribute("data-channel-epoch","1");
  await expect(repeat).toHaveAttribute("data-channel-epoch","2");
  await expect(trace.locator('[data-kind="basic_ack"]')).toHaveAttribute("data-route","ack");
  await expect(trace.locator('[data-kind="returned"]')).toHaveAttribute("data-route","queue");
  await expect(trace.locator('[data-kind="redeliver"]')).toHaveAttribute("data-route","deliver");
  await expect(trace.locator('[data-kind="suppressed"]')).toHaveAttribute("data-route","consumer");
  await expect(page.locator("#rb-duplicates")).toHaveText("0");
});

test("perder o publisher confirm grava dois envelopes com a mesma chave sem redelivery", async ({ page }) => {
  await page.goto("/labs/mensageria/capacidade?servico=rabbitmq");
  const traffic = page.locator(".phx-connected #cap-play");
  const production = page.locator("#cap-producer-rate");
  await playback(traffic, false);
  await production.press("Home");
  await production.press("ArrowRight");
  await expect(page.locator("#cap-producer-rate-value")).toHaveText("1");
  await page.locator("#cap-reset").click();
  await expect(page.locator("#cap-second")).toHaveText("0");
  await page.locator("#cap-online").click();
  await expect(page.locator("#rb-connection-1")).toBeDisabled();
  await page.locator("#rb-dedup").click();
  await page.locator("#rb-lose-confirm").click();

  await playback(traffic, true);
  await expect(page.locator("#rb-publish-status")).toContainText("M001 foi gravada");
  await playback(traffic, false);
  await expect(page.locator("#rb-confirmed")).toHaveText("0");
  await expect(page.locator("#rb-committed")).toHaveText("1");
  await production.press("Home");
  await expect(page.locator("#cap-producer-rate-value")).toHaveText("0");
  await playback(traffic, true);

  await expect(page.locator("#rb-ready")).toHaveText("2");
  await expect(page.locator("#rb-committed")).toHaveText("2");
  await expect(page.locator("#rb-confirmed")).toHaveText("1");
  await expect(page.locator("#rb-publish-envelopes strong").filter({ hasText: /M001/ })).toHaveCount(2);
  await page.locator("#cap-online").click();
  await expect(page.locator("#rb-suppressed")).toHaveText("1");
  await expect(page.locator("#rb-acks")).toHaveText("2");
  await expect(page.locator("#rb-publish-envelopes")).toContainText("Efeito suprimido");
  await expect(page.locator("#rb-redelivered")).toHaveText("0");
  await expect(page.locator("#rb-effects")).toHaveText("1");
});

test("classic depende de seu host e quorum continua no líder eleito com dois membros", async ({ page }) => {
  await page.goto("/labs/mensageria/capacidade?servico=rabbitmq");
  const clock = page.locator(".phx-connected #cap-play");
  await playback(clock, false);
  await page.locator("#cap-online").click();
  await expect(page.locator("#cap-online")).toContainText("Reconectar");
  await page.locator("#cap-reset").click();
  await expect(page.locator("#cap-second")).toHaveText("0");
  await page.locator("#rb-section-queues").click();
  await expect(page.locator("#rq-classic")).toHaveAttribute("data-serving", "true");
  await page.locator("#rb-replica-1").click();
  await expect(page.locator("#rq-classic")).toHaveAttribute("data-serving", "false");
  await expect(page.locator("#rq-quorum-node-2")).toContainText("Líder");

  await playback(clock, true);
  const confirmed = page.locator('#rq-quorum [data-rq="confirms"]');
  await expect.poll(async () => Number(await confirmed.textContent())).toBeGreaterThan(0);
  await playback(clock, false);
  await expect(page.locator('#rq-classic [data-rq="confirms"]')).toHaveText("0");
  await expect(page.locator('#rq-quorum [data-rq="acks"]')).toHaveText("0");
  const offered = await page.locator("#rq-offered").textContent();
  await expect(page.locator('#rq-classic [data-rq="waiting"]')).toHaveText(offered);
  await expect(confirmed).toHaveText(offered);

  await page.locator("#rb-replica-2").click();
  await expect(page.locator("#rq-quorum")).toHaveAttribute("data-serving", "false");
  await page.locator("#rb-replica-1").click();
  await expect(page.locator("#rq-classic")).toHaveAttribute("data-serving", "true");
  await expect(page.locator("#rq-quorum-node-3")).toContainText("Líder");
  await page.locator("#rb-section-channels").click();
  await expect(page.locator("#rb-hold")).toBeVisible();
});

test("prefetch reserva trabalho no leitor lento e baixar o limite conserva o crédito já usado", async ({ page }) => {
  await page.goto("/labs/mensageria/capacidade?servico=rabbitmq");
  const clock = page.locator(".phx-connected #cap-play");
  const production = page.locator("#cap-producer-rate");
  const speed = id => page.locator("#rb-reader-rate-" + id);
  const meter = (id, name) => page.locator(`#rb-reader-${id} [data-rb-reader="${name}"]`);
  await playback(clock, false);
  await production.press("Home");
  for (let i = 0; i < 8; i++) await production.press("ArrowRight");
  await expect(page.locator("#cap-producer-rate-value")).toHaveText("8");
  await page.locator("#cap-workers").selectOption("2");
  await page.locator("#cap-reset").click();
  await expect(page.locator("#cap-second")).toHaveText("0");
  await page.locator("#rb-prefetch").selectOption("8");
  await speed(1).fill("0");
  await expect(meter(1, "estimate")).toHaveText("0/s");
  await speed(2).fill("8");
  await speed(2).press("Enter");
  await expect(page).toHaveURL(/capacidade\?servico=rabbitmq$/);
  await expect(meter(2, "estimate")).toHaveText("8/s");

  await playback(clock, true);
  await expect(meter(1, "buffer")).toHaveText("4");
  await playback(clock, false);
  await expect(meter(2, "measured")).toHaveText("4/s");
  await expect(page.locator("#rb-ready")).toHaveText("0");
  await production.press("Home");
  await expect(page.locator("#cap-producer-rate-value")).toHaveText("0");
  await playback(clock, true);
  await expect(meter(2, "after")).toHaveText("0");
  await playback(clock, false);
  await expect(page.locator("#rb-reader-skew")).toContainText("C1 mantém 4 no buffer");
  await expect(page.locator("#rb-rate-measured")).toHaveText("0/s");

  await page.locator("#rb-prefetch").selectOption("1");
  await expect(meter(1, "unacked")).toHaveText("4");
  await expect(page.locator("#rb-reader-1")).toContainText("Acima do novo prefetch");
  await page.locator("#rb-connection-1").click();
  await expect(page.locator("#rb-ready")).toHaveText("4");
  await page.locator("#rb-prefetch").selectOption("8");
  await playback(clock, true);
  await expect(page.locator("#rb-effects")).toHaveText("8");
  await expect(page.locator("#rb-redelivered")).toHaveText("4");
});

test("o ensaio guiado compara o crédito de C1 com os efeitos de C2 mudando só prefetch", async ({ page }) => {
  await page.goto("/labs/mensageria/comparar?tab=guide");
  await page.locator(".phx-connected #guide-pick-rabbitmq").click();
  const guide = page.locator("#guide-recipe-slow_reader a");
  const path = await guide.getAttribute("href");
  const popup = page.waitForEvent("popup");
  await guide.click();
  const lab = await popup;

  try {
    const clock = lab.locator(".phx-connected #cap-play");
    await expect(lab.locator("#study-instructions")).toContainText("Um leitor parado");
    await expect(lab.locator("#rb-prefetch")).toHaveValue("1");
    await expect(lab.locator("#rb-reader-rate-1")).toHaveValue("0");
    await expect(lab.locator("#rb-reader-rate-2")).toHaveValue("");
    await expect(lab.locator("#cap-producer-rate-value")).toHaveText("8");
    await expect(lab.locator("#cap-consumer-rate-value")).toHaveText("8");
    await expect.poll(async () => Number(await lab.locator("#cap-second").textContent())).toBeGreaterThanOrEqual(2);
    await playback(clock, false);
    await expect(lab.locator('#rb-reader-1 [data-rb-reader="buffer"]')).toHaveText("1");
    await expect(lab.locator('#rb-reader-2 [data-rb-reader="measured"]')).toHaveText("1/s");
    await lab.locator("#rb-prefetch").selectOption("8");
    await playback(clock, true);
    await expect(lab.locator('#rb-reader-1 [data-rb-reader="buffer"]')).toHaveText("8");
    await expect(lab.locator('#rb-reader-2 [data-rb-reader="after"]')).toHaveText("8");
    await expect(lab.locator('#rb-rate-measured')).toHaveText("8/s");
    await expect(lab.locator("#rb-credit-contrast")).toContainText("8 já passaram pelo handler");
    await expect(lab.locator('#rb-slow-exercise')).toHaveAttribute("href", path);
    await expect(lab.locator("#cap-workers")).toHaveValue("2");
    await expect(lab.locator("#cap-producer-rate-value")).toHaveText("8");
    await expect(lab.locator("#cap-consumer-rate-value")).toHaveText("8");
  } finally { await lab.close(); }

  await page.goto("/caderno.html#protocolos");
  const book = page.locator("a").filter({hasText:"Um leitor parado"});
  await expect(book).toHaveAttribute("href", path);
});

test("a receita de queda de N1 inicia as duas filas já no mesmo corte", async ({ page }) => {
  await page.goto("/labs/mensageria/capacidade?servico=rabbitmq&ensaio=queda-do-no#live-rabbitmq");
  await expect(page.locator(".phx-connected #study-instructions")).toContainText("O nó da classic caiu");
  await expect(page.locator("#rq-classic")).toHaveAttribute("data-serving", "false");
  await expect(page.locator("#rq-quorum-node-2")).toContainText("Líder");
  await expect.poll(async () => Number(await page.locator('#rq-quorum [data-rq="confirms"]').textContent())).toBeGreaterThan(0);
  await expect(page.locator('#rq-classic [data-rq="confirms"]')).toHaveText("0");
  await page.locator("#rb-replica-2").click();
  await expect(page.locator("#rq-quorum")).toHaveAttribute("data-serving", "false");
});
