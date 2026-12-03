import { expect, test } from "playwright/test";

const failures = "/labs/mensageria";
const capacity = failures + "/capacidade";
const distribution = failures + "/distribuicao";
const compare = failures + "/comparar";
const profiles = ["sqs", "rabbitmq", "kafka", "mongo", "redis"];
const browserErrors = new WeakMap();

test.beforeEach(async ({ page, baseURL }) => {
  const errors = [];
  browserErrors.set(page, errors);
  page.on("pageerror", error => errors.push(error.message));
  page.on("response", response => {
    if (new URL(response.url()).origin === new URL(baseURL).origin && response.status() >= 400) {
      errors.push(response.status() + " " + response.url());
    }
  });
});

test.afterEach(async ({ page }) => {
  expect(browserErrors.get(page)).toEqual([]);
});

async function open(page, url) {
  await page.goto(url);
  await expect(page.locator(".phx-connected #cap-play")).toBeVisible();
}

async function play(page, running) {
  const control = page.locator("#cap-play");
  if (await control.getAttribute("aria-pressed") !== String(running)) await control.click();
  await expect(control).toHaveAttribute("aria-pressed", String(running));
}

async function rate(page, id, value) {
  const slider = page.locator("#" + id);
  await slider.press(value === 100 ? "End" : "Home");
  if (value !== 100) {
    for (let i = 0; i < value; i++) await slider.press("ArrowRight");
  }
  await expect(page.locator("#" + id + "-value")).toHaveText(String(value));
}

function number(locator) {
  return locator.textContent().then(Number);
}

function metric(page, profile, name) {
  return page.locator("#cap-row-" + profile + ' [data-reading="' + name + '"]');
}

async function freshRun(page, production) {
  await open(page, capacity);
  await play(page, false);
  await rate(page, "cap-producer-rate", production);
  await page.locator("#cap-reset").click();
  await expect(page.locator("#cap-published")).toHaveText("0");
  await expect(page.locator("#cap-second")).toHaveText("0");
}

async function cycle(page) {
  const clock = page.locator("#ob-tick");
  const tick = await number(clock);
  await page.locator("#ob-step").click();
  await expect(clock).toHaveText(String(tick + 1));
}

async function advanceUntil(page, condition, description) {
  for (let tick = 0; tick < 20; tick++) {
    if (await condition()) return;
    await cycle(page);
  }
  expect(await condition(), description).toBe(true);
}

function row(page, profile) {
  return page.locator("#ob-row-" + profile);
}

function reading(service, value) {
  return service.locator('[data-counter="' + value + '"]');
}

test("medir dez IDs por segundo, saturação dos leitores e drenagem com a origem em zero", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Messaging labs");
  await page.getByRole("link", { name: /Throughput.*Adjust arrival/ }).click();
  await expect(page.locator(".phx-connected #cap-play")).toBeVisible();
  await expect(page).toHaveURL(new RegExp(capacity + "$"));
  await expect(page.locator("#cap-play")).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("#cap-producer-rate")).toHaveValue("10");
  await expect(page.locator("#cap-consumer-rate")).toHaveValue("2");
  await expect(page.locator("#cap-workers")).toHaveValue("2");
  await expect.poll(() => number(page.locator("#cap-second"))).toBeGreaterThan(0);
  await play(page, false);

  const seconds = await number(page.locator("#cap-second"));
  await expect(page.locator("#cap-published")).toHaveText(String(10 * seconds));
  for (const profile of ["sqs", "rabbitmq", "kafka"]) {
    await expect(metric(page, profile, "capacity")).toHaveText("4");
    await expect(metric(page, profile, "consumed")).toHaveText("4");
    await expect(metric(page, profile, "delta")).toHaveText("+6");
    await expect(metric(page, profile, "backlog")).toHaveText(String(6 * seconds));
  }
  for (const profile of ["mongo", "redis"]) {
    await expect(metric(page, profile, "consumed")).toHaveText("2");
    await expect(metric(page, profile, "backlog")).toHaveText(String(8 * seconds));
    await expect(page.locator("#cap-row-" + profile)).toContainText((16 * seconds) + " cópias");
  }

  await page.locator("#cap-partitions").selectOption("1");
  await expect(metric(page, "kafka", "capacity")).toHaveText("2");
  await page.locator("#cap-brokers").selectOption("3");
  await expect(page.locator(".cap-broker")).toHaveCount(3);
  await expect(page.locator("#cap-broker-3")).toContainText("Nenhuma partição líder");
  await expect(metric(page, "kafka", "capacity")).toHaveText("2");
  await page.locator("#cap-partitions").selectOption("2");
  await expect(metric(page, "kafka", "capacity")).toHaveText("4");

  await rate(page, "cap-producer-rate", 0);
  await rate(page, "cap-consumer-rate", 100);
  await play(page, true);
  await expect(metric(page, "kafka", "backlog")).toHaveText("0");
  await expect(metric(page, "mongo", "backlog")).toHaveText("0");
  await play(page, false);
  await expect(page.locator("#cap-published")).toHaveText(String(seconds * 10));

  await rate(page, "cap-producer-rate", 100);
  await rate(page, "cap-consumer-rate", 0);
  await play(page, true);
  await expect(metric(page, "sqs", "delta")).toHaveText("+100");
  await play(page, false);
  await expect(metric(page, "sqs", "consumed")).toHaveText("0");
  await expect(metric(page, "kafka", "consumed")).toHaveText("0");
});

test("aplicar a mesma pausa e a mesma carga ao navegar, recarregar e retomar", async ({ page }) => {
  await freshRun(page, 2);
  await play(page, true);
  await expect.poll(() => number(page.locator("#cap-published"))).toBeGreaterThanOrEqual(2);
  await play(page, false);
  const published = await page.locator("#cap-published").innerText();
  const second = await page.locator("#cap-second").innerText();

  for (const url of [distribution, failures, compare, compare + "?tab=timeline", compare + "?tab=guide"]) {
    await open(page, url);
    await expect(page.locator("#cap-published")).toHaveText(published);
    await expect(page.locator("#cap-second")).toHaveText(second);
    await expect(page.locator("#cap-play")).toHaveAttribute("aria-pressed", "false");
    await expect(page.locator("#cap-producer-rate")).toHaveValue("2");
  }
  await page.reload();
  await expect(page.locator(".phx-connected #cap-second")).toHaveText(second);
  await play(page, true);
  await expect.poll(() => number(page.locator("#cap-second"))).toBeGreaterThan(Number(second));
  await open(page, distribution);
  const count = page.locator("#dist-publication-count");
  const before = await number(count);
  await expect.poll(() => number(count)).toBeGreaterThan(before);
  await play(page, false);
  await expect(count).toHaveText(await page.locator("#cap-published").innerText());
});

test("acompanhar os cinco serviços, cortar a entrega e processar o ID venenoso após reparo", async ({ page }) => {
  await freshRun(page, 2);
  await page.locator("#cap-partitions").selectOption("1");
  await expect(metric(page, "kafka", "capacity")).toHaveText("2");
  await open(page, failures);
  await expect(page.locator(".ob-row")).toHaveCount(5);
  await expect(row(page, "kafka").locator(".ob-capacity")).toContainText(/1\s*\/\s*2/);
  await expect(row(page, "redis").locator(".ob-capacity")).toContainText(/2\s*\/\s*2/);
  await page.locator("#ob-link").click();
  await expect(page.locator("#ob-link")).toHaveAccessibleName(/Reconectar/);
  await play(page, true);
  await expect.poll(() => number(page.locator("#ob-published"))).toBeGreaterThan(0);
  await play(page, false);

  const admitted = await number(page.locator("#ob-published"));
  const lastId = await number(page.locator("#cap-published"));
  const lastBatch = [lastId - 1, lastId].map(id => "M" + String(id).padStart(3, "0"));
  for (const profile of profiles) {
    for (const event of lastBatch) {
      await expect(row(page, profile).locator(".ob-seen")).toContainText(event);
    }
  }
  await expect(reading(row(page, "redis"), "lost")).toHaveText(String(2 * admitted));
  await expect(reading(row(page, "kafka"), "lost")).toHaveText("0");
  await expect(row(page, "kafka").locator(".ob-map-caption")).toContainText(admitted + " em espera");
  await expect(row(page, "redis").locator(".ob-map-caption")).toContainText("0 em espera");
  await page.locator("#ob-link").click();
  await expect(page.locator("#ob-link")).toHaveAccessibleName(/Cortar/);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await cycle(page);
  await expect(reading(row(page, "kafka"), "delivered")).toHaveText("1");
  await expect(reading(row(page, "redis"), "effects")).toHaveText("0");
  const pulse = row(page, "kafka").locator(".ob-packet").first();
  await expect(pulse).toBeAttached();
  await expect(pulse).toHaveCSS("animation-name", "none");

  await freshRun(page, 1);
  await open(page, failures);
  await expect(page.locator("#ob-redrive")).toBeDisabled();
  await page.locator("#ob-poison").click();
  await expect(page.locator("#ob-poison")).toHaveAttribute("aria-pressed", "true");
  await play(page, true);
  await expect.poll(() => number(page.locator("#ob-published"))).toBeGreaterThan(0);
  await play(page, false);
  const sqs = row(page, "sqs");
  const rabbit = row(page, "rabbitmq");
  await advanceUntil(page, async () =>
    (await sqs.locator(".ob-quarantine").count()) > 0 &&
    (await rabbit.locator(".ob-quarantine").count()) > 0, "M001 chega às duas filas de falhas");
  await page.locator("#ob-inspect-sqs").click();
  await expect(sqs.locator(".ob-dlq-list")).toContainText("M001");
  await page.locator("#ob-repair").click();
  await page.locator("#ob-redrive").click();
  await expect(page.locator("#ob-redrive")).toBeDisabled();
  await expect(sqs.locator(".ob-events")).toContainText(/Reenvio\s*M001/);
  const succeeded = sqs.locator(".ob-events strong").filter({ hasText: /Efeito aplicado\s*M001/ });
  await advanceUntil(page, async () => (await succeeded.count()) > 0, "o ID reenviado aplica o efeito");
  await expect(succeeded).toBeVisible();
  await page.locator("#ob-view-rules").click();
  await expect(row(page, "redis").locator(".ob-policy")).toContainText("Sem DLQ");
});

test("retransmitir um segmento mantém o leitor conectado e preserva o push", async ({ page }) => {
  await freshRun(page, 2);
  await open(page, failures);
  await page.locator("#ob-settings").click();
  await page.locator("#ob-seed").fill("28");
  await page.locator("#ob-seed").press("Tab");
  await page.locator("#ob-faults").click();
  await expect(page.locator("#ob-faults")).toHaveAttribute("aria-checked", "true");
  await play(page, true);
  await expect(page.locator("#ob-tick")).toHaveText("1");
  await play(page, false);
  await advanceUntil(page, async () => (await number(page.locator("#ob-tick"))) === 3, "fase três");
  await expect(page.locator("#ob-network")).toContainText("Retransmissão");
  await expect(page.locator("#ob-link")).toContainText("Cortar conexão");
  await expect(reading(row(page, "redis"), "lost")).toHaveText("0");
  await page.locator("#ob-inspect-rabbitmq").click();
  await expect(row(page, "rabbitmq").locator(".ob-events")).toContainText(/confirmação aguarda/i);
  await cycle(page);
  await expect(page.locator("#ob-network")).not.toContainText("Retransmissão");
  await expect(row(page, "rabbitmq").locator(".ob-events")).toContainText("basic.ack");
});

test("consultar as garantias dos cinco serviços e as fontes do guia", async ({ page }) => {
  await open(page, compare + "?tab=guide");
  await expect(page.locator("#failure-guide tbody tr")).toHaveCount(5);
  const hosts = await page.locator("#failure-guide tbody tr").evaluateAll(rows =>
    rows.map(row => [...new Set([...row.querySelectorAll("a")].map(link => new URL(link.href).hostname))]));
  expect(hosts).toEqual(["docs.aws.amazon.com", "www.rabbitmq.com", "kafka.apache.org", "www.mongodb.com", "redis.io"].map(host => [host]));
  await page.locator(".delivery-boundary summary").click();
  await expect(page.locator(".delivery-boundary p")).toContainText("assinatura SNS");
  await open(page, failures + "?tab=timeline");
  await expect(page).toHaveURL(new RegExp(compare + "\\?tab=timeline$"));
  await expect(page.getByRole("navigation", { name: "Estudo A/B" }).getByText("Linha do tempo")).toHaveAttribute("aria-current", "page");
});

test("inspecionar a ação que repetiu o efeito no comparador", async ({ page }) => {
  await freshRun(page, 1);
  await open(page, compare);
  await page.locator("#scenario-select").selectOption("before_ack");
  await page.locator("#suggest-pair").click();
  await expect(page.locator("#profile-right")).toHaveValue("sqs");
  await page.locator("#policy-right").click();
  await expect(page.locator("#policy-right")).toHaveAttribute("aria-checked", "true");
  const next = page.locator("#next");
  const history = page.locator("#history-seek");
  for (let i = 0; i < 16 && !(await next.isDisabled()); i++) {
    const before = Number(await history.inputValue());
    await next.click();
    await expect(history).toHaveValue(String(before + 1));
  }
  await expect(next).toBeDisabled();
  for (const [side, effects] of [["left", "2"], ["right", "1"]]) {
    await expect(page.locator('[id^="reading-' + side + '-deliveries-"]')).toHaveText("2");
    await expect(page.locator('[id^="reading-' + side + '-effects-"]')).toHaveText(effects);
  }
  await page.locator("#inspect-left").click();
  const trail = page.locator("#history-left-sqs-1");
  await trail.getByRole("button", { name: /Efeito duplicado/ }).click();
  await expect(trail.locator(".history-proof")).toContainText("Efeito duplicado · M001");
  await trail.getByRole("button", { name: "Rever na bancada" }).click();
  await expect(page.locator("#latest")).toBeVisible();
  await expect(page.locator("#inspect-left")).toContainText("M001");
});

test("comparar atribuição e offsets por chave no Kafka", async ({ page }) => {
  await open(page, distribution);
  await page.locator(".phx-connected #dist-profile").selectOption("kafka");
  await page.locator("#kafka-size-3").click();
  await expect(page.locator(".kafka-partition")).toHaveCount(3);
  const traffic = page.locator("#cap-play");
  if (await traffic.getAttribute("aria-pressed") === "true") await traffic.click();
  await page.locator("#dist-manual").click();
  await page.locator("#dist-batch").click();
  await expect(page.locator("#kafka-ledger tbody tr")).toHaveCount(4);
  const cells = id => page.locator("#kafka-record-" + id + " td");
  await expect(cells(1).nth(3)).toHaveText("A + B");
  const partition = await cells(1).nth(1).innerText();
  await expect(cells(4).nth(1)).toHaveText(partition);
  await expect(cells(1).nth(0)).toHaveText("conta-40");
  await expect(cells(4).nth(0)).toHaveText("conta-40");
  expect(Number(await cells(4).nth(2).innerText())).toBeGreaterThan(Number(await cells(1).nth(2).innerText()));
  await page.locator("#dist-shared").click();
  await expect(cells(1).nth(3)).toHaveText(/^\s*[AB]\s*$/);
  await expect(cells(4).nth(3)).toHaveText(await cells(1).nth(3).innerText());
  await expect(page.locator("#dist-publication-count")).toHaveText("4");
});

test("caderno preserva o ensaio da mesma aba e deixa operar a fonte no monitor", async ({ page }) => {
  await freshRun(page, 1);
  await play(page, true);
  await expect.poll(() => number(page.locator("#cap-published"))).toBeGreaterThan(0);
  await play(page, false);
  const previous = await number(page.locator("#cap-published"));

  await open(page, compare + "?tab=guide");
  await page.getByRole("link", { name: /Caderno de projeto/ }).click();
  await expect(page).toHaveURL(/\/caderno\.html$/);
  const monitor = page.frameLocator('iframe[src*="/labs/mensageria/monitor"]');
  const key = monitor.locator(".phx-connected #cap-play");
  await expect(key).toHaveAttribute("aria-pressed", "false");
  await expect(monitor.locator("#cap-published")).toHaveText(String(previous));
  await key.click();
  await expect.poll(() => number(monitor.locator("#cap-published"))).toBeGreaterThan(previous);
  await key.click();
  await expect(key).toHaveAttribute("aria-pressed", "false");
  const finalCount = await monitor.locator("#cap-published").innerText();
  await monitor.locator(".cap-return").click();
  await expect(page).toHaveURL(new RegExp(capacity + "$"));
  await expect(page.locator(".phx-connected #cap-published")).toBeVisible();
  await expect(page.locator("#cap-published")).toHaveText(finalCount);
  await expect(page.locator("#cap-play")).toHaveAttribute("aria-pressed", "false");
});

test("organizar os controles em celular e ultrawide e preservar a operação por teclado", async ({ page }) => {
  for (const width of [390, 3440]) {
    await page.setViewportSize({ width, height: width === 390 ? 844 : 1080 });
    for (const url of [capacity, failures, distribution, compare, compare + "?tab=timeline", compare + "?tab=guide", "/caderno.html"]) {
      await page.goto(url);
      const surface = url === "/caderno.html"
        ? page.frameLocator('iframe[src*="/labs/mensageria/monitor"]')
        : page;
      const key = surface.locator(".phx-connected #cap-play");
      await expect(key).toBeVisible();
      expect((await key.boundingBox()).height, url).toBeGreaterThanOrEqual(44);
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), url).toBe(true);
      if (width === 3440) {
        const main = await page.locator("main").first().boundingBox();
        expect(main.width, url).toBeLessThanOrEqual(1450);
        expect(Math.abs(main.x - (width - main.width) / 2), url).toBeLessThanOrEqual(2);
      }
    }
  }
  await open(page, capacity);
  await play(page, false);
  const key = page.locator("#cap-play");
  await key.focus();
  await key.press("Space");
  await expect(key).toHaveAttribute("aria-pressed", "true");
  await key.press("Space");
  await expect(key).toHaveAttribute("aria-pressed", "false");
});

test("roteiro guiado inicia sozinho no comparador e continua na linha do tempo", async ({ page }) => {
  await open(page, compare);
  const history = page.locator("#history-seek");
  await expect(history).toBeAttached();
  await expect.poll(async () => Number(await history.inputValue())).toBeGreaterThan(0);
  const position = Number(await history.inputValue());
  const tabs = page.getByRole("navigation", { name: "Estudo A/B" });
  await tabs.getByRole("link", { name: "Linha do tempo" }).click();
  await expect(page.locator(".trace-list")).toBeVisible();
  await expect.poll(async () => Number(await history.inputValue())).toBeGreaterThan(position);
  await play(page, false);
  const stationary = Number(await history.inputValue());
  await tabs.getByRole("link", { name: "Roteiro" }).click();
  await expect(history).toHaveValue(String(stationary));
});

test("comparar uma rajada de 40 com a capacidade e acompanhar a drenagem real", async ({ page }) => {
  await freshRun(page, 10);
  await page.locator("#cap-arrival-pattern").selectOption("burst");
  await expect(page.locator(".cap-next-offer")).toContainText("40");
  await expect(page.locator(".cap-cycle span")).toHaveText(["40", "0", "0", "0"]);
  await play(page, true);
  const first = page.locator("#cap-inspecao");
  await expect(first.locator("[data-inspect=arrived]")).toHaveText("40");
  await expect(first.locator("[data-inspect=consumed]")).toHaveText("4");
  await expect(first.locator("#cap-drain")).toHaveText("9 s virtuais");
  await expect(first.locator("[data-inspect=arrived]")).toHaveText("0");
  await play(page, false);
  const second = await number(page.locator("#cap-second"));
  const backlog = await number(metric(page, "kafka", "backlog"));
  await expect(first.locator("#cap-drain")).toHaveText(Math.ceil(backlog / 4) + " s virtuais");
  await first.locator("#cap-drain-source").click();
  await expect(page.locator("#cap-producer-rate")).toHaveValue("0");
  await expect(page.locator("#cap-second")).toHaveText(String(second));
  await rate(page, "cap-consumer-rate", 100);
  await play(page, true);
  await expect(first.locator("#cap-drain")).toHaveText("Sem pendências");
  expect(await number(page.locator("#cap-second"))).toBeGreaterThan(second);
});

test("seguir um serviço da comparação para o rastreamento preserva a fonte e o foco em tela pequena", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await freshRun(page, 3);
  const select = page.getByRole("link", { name: "Inspecionar Redis Pub/Sub" });
  await select.focus();
  await select.press("Enter");
  await expect(page.locator("#cap-inspect-title")).toHaveText("Redis Pub/Sub");
  await expect(select).toHaveAttribute("aria-current", "true");
  await expect(page.locator("#cap-inspecao")).toBeInViewport();
  await page.locator("#cap-inspect-failures").click();
  await expect(page).toHaveURL(/mensageria\?servico=redis$/);
  await expect(page.locator("#ob-trace-redis")).toBeVisible();
  await expect(page.locator("#cap-play")).toHaveAttribute("aria-pressed", "false");
  await expect(page.locator("#cap-producer-rate")).toHaveValue("3");
  await play(page, true);
  await expect(page.locator("#ob-trace-title-redis")).toContainText("M001");
  await play(page, false);
  const total = await number(page.locator("#cap-published"));
  await page.locator(".cap-return").click();
  await expect(page.locator("#cap-inspect-title")).toHaveText("Redis Pub/Sub");
  await expect(page.locator("#cap-published")).toHaveText(String(total));
  await expect(page.locator("#cap-play")).toHaveAttribute("aria-pressed", "false");
});

test("acompanhar as amostras abertas e operar o tráfego junto às partições", async ({ page }) => {
  await open(page, capacity);
  await page.locator("#cap-partitions").selectOption("6");
  await page.getByRole("link", { name: "Ver partições" }).click();
  const button = await page.locator("#cap-play").boundingBox();
  const part = await page.locator("#cap-partition-0").boundingBox();
  expect(button.y).toBeGreaterThanOrEqual(0);
  expect(button.y + button.height).toBeLessThan(part.y);
  await page.locator("#cap-partition-0 a").click();
  await expect(page.locator("#cap-reader-1")).toBeFocused();

  await page.getByRole("link", { name: "Inspecionar Redis Pub/Sub" }).click();
  await expect(page.locator("#cap-inspect-title")).toHaveText("Redis Pub/Sub");
  const samples = page.locator(".inspect-samples");
  await samples.locator("summary").click();
  await expect(samples).toHaveAttribute("open", "");
  const from = await number(page.locator("#cap-second"));
  await expect.poll(() => number(page.locator("#cap-second"))).toBeGreaterThan(from);
  await expect(samples).toHaveAttribute("open", "");
  await expect(samples.locator("tbody tr").first().locator("td")).toHaveText(["10", "2"]);
  await expect(samples.locator("tbody tr").first()).toBeVisible();
});

test("levar a fonte pausada pelas abas com o teclado e consultar as leituras do serviço", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await open(page, capacity);
  await expect.poll(() => number(page.locator("#cap-published"))).toBeGreaterThan(0);
  await play(page, false);
  const count = await number(page.locator("#cap-published"));
  const timeOrigin = await page.evaluate(() => performance.timeOrigin);
  const nav = page.getByRole("navigation", { name: "Messaging labs" });
  const bench = nav.getByRole("link", { name: "A/B bench" });
  await bench.focus();
  await bench.press("Enter");
  await expect(bench).toHaveAttribute("aria-current", "page");
  expect(await page.evaluate(() => performance.timeOrigin)).toBe(timeOrigin);

  const source = page.getByRole("region", { name: "Controle do tráfego de capacidade" });
  await expect(source.locator("#cap-play")).toHaveAttribute("aria-pressed", "false");
  await expect(source.locator("#cap-published")).toHaveText(String(count));
  await expect(source.getByText("SNS + SQS · concluídos", { exact: true })).toBeVisible();
  await expect(source.locator('[data-waiting="true"] dt')).toHaveText("Pendentes");

  const guide = nav.getByRole("link", { name: "Service guide" });
  await guide.focus();
  await guide.press("Enter");
  await expect(guide).toHaveAttribute("aria-current", "page");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Guia de serviços");
  await expect(source.locator("#cap-published")).toHaveText(String(count));
  await expect(source.getByText("Última janela", { exact: true })).toBeVisible();
  await page.locator(".studio-header").getByRole("link", { name: "Handbook", exact: true }).click();
  await expect(page.frameLocator("iframe").locator(".phx-connected #cap-published")).toHaveText(String(count));
});

test("alternar a escala da curva sem mudar o serviço, o estoque ou a pausa", async ({ page }) => {
  await open(page, capacity);
  await expect.poll(() => number(page.locator("#cap-second"))).toBeGreaterThanOrEqual(2);
  await play(page, false);
  const kafka = page.locator("#cap-row-kafka");
  const stock = await number(metric(page, "kafka", "backlog"));
  const change = page.getByRole("link", { name: "Variação", exact: true });
  await change.focus();
  await change.press("Enter");
  await expect(change).toHaveAttribute("aria-current", "true");
  await expect(kafka.locator(".cap-spark")).toHaveAccessibleName(/Variação do saldo em IDs/);
  await expect(kafka.locator(".cap-window-net")).toHaveText("+" + stock + " IDs");
  await expect(metric(page, "kafka", "backlog")).toHaveText(String(stock));

  await page.locator("#cap-row-redis .cap-service-choice").click();
  await expect(page).toHaveURL(/servico=redis&historico=variacao$/);
  await expect(page.locator("#cap-inspect-title")).toHaveText("Redis Pub/Sub");
  await expect(page.locator("#cap-play")).toHaveAttribute("aria-pressed", "false");
  await expect(change).toHaveAttribute("aria-current", "true");
  await play(page, true);
  await expect.poll(() => number(metric(page, "kafka", "backlog"))).toBeGreaterThan(stock);
  await expect(change).toHaveAttribute("aria-current", "true");
  await play(page, false);
  await page.getByRole("link", { name: "Total", exact: true }).click();
  await expect(kafka.locator(".cap-spark")).toHaveAccessibleName(/Total de pendentes em IDs/);
  await expect(page).toHaveURL(/servico=redis$/);
});
