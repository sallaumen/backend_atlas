import { expect, test } from "playwright/test";

const base = "/labs/mensageria";
const bench = base + "/comparar";

test("abrir o exercício do guia e preservar o ensaio original", async ({ page }) => {
  await page.goto(bench + "?tab=guide");
  const source = page.locator(".phx-connected #cap-play");
  await source.click();
  await expect(source).toHaveAttribute("aria-pressed", "false");
  const original = await page.locator("#cap-published").innerText();
  const launch = page.locator("#guide-rabbit-kafka");
  await expect(launch).toContainText("nova aba");
  const exerciseOpened = page.waitForEvent("popup");
  await launch.click();
  const exercise = await exerciseOpened;
  try {
    await expect(exercise.locator(".phx-connected #scenario-select")).toHaveValue("before_ack");
    await expect(exercise.locator("#profile-left")).toHaveValue("rabbitmq");
    await expect(exercise.locator("#profile-right")).toHaveValue("kafka");
    await expect(exercise).toHaveURL(new RegExp(bench + "$"));
    await expect(exercise.locator("#cap-play")).toHaveAttribute("aria-pressed", "true");
    await expect(exercise.locator("#history-seek")).toBeVisible();
    await exercise.locator("#cap-play").click();
    const step = await exercise.locator("#history-seek").inputValue();
    await exercise.reload();
    await expect(exercise.locator(".phx-connected #history-seek")).toHaveValue(step);
    await expect(exercise.locator("#profile-right")).toHaveValue("kafka");
  } finally {
    await exercise.close();
  }
  await expect(source).toHaveAttribute("aria-pressed", "false");
  await expect(page.locator("#cap-published")).toHaveText(original);
});

test("localizar um ID antigo do produtor mesmo depois que a partição muda", async ({ page }) => {
  await page.goto(base + "/distribuicao?profile=kafka&mode=shared&partitions=3");
  const count = page.locator(".phx-connected #dist-publication-count");
  await expect.poll(async () => Number(await count.innerText())).toBeGreaterThanOrEqual(20);
  const find = page.locator("#dist-pin-id");
  await find.fill("M001");
  await find.press("Enter");
  const pin = page.locator("#dist-pinned-record");
  await expect(pin).toContainText("conta-40");
  await expect(pin).toContainText("Offset 0");
  await expect(page.locator("#kafka-record-1")).toHaveCount(0);
  await page.locator("#dist-independent").click();
  await expect(pin).toContainText("A + B");
  await expect(page.locator(".dist-lane[data-tracked=true]")).toHaveCount(2);
  await expect(page.locator(".kafka-partition[data-tracked=true]")).toContainText("M001 · offset 0");
  await page.locator("#kafka-size-1").click();
  await expect(pin).toContainText("P0");
  await find.fill("999999999");
  await find.press("Enter");
  await expect(page.locator("#dist-pin-error")).toContainText("já publicado");
  await expect(pin).toContainText("M001");
  await pin.getByRole("button", {name:"Soltar ID"}).click();
  await expect(pin).toHaveCount(0);
});

test("SQS conserva a corrida de recibos ao navegar e distingue as duas DLQs", async ({ page }) => {
  await page.goto(base + "/capacidade?servico=sqs");
  const lab = page.locator(".phx-connected #live-sqs");
  await expect(lab).toBeVisible();
  await expect(page.locator("#cap-kafka-map")).toHaveCount(0);
  await lab.locator("#sqs-visibility").selectOption("1");
  await lab.locator("#sqs-work").selectOption("4");
  await lab.locator("#sqs-max_receives").selectOption("2");
  await lab.locator("#sqs-handler").click();
  await expect(lab.locator("#sqs-handler")).toHaveAttribute("aria-pressed", "true");
  await lab.locator("#sqs-redrive > summary").click();
  await expect.poll(async () => Number(await lab.locator("#sqs-queue-dlq").innerText()), {timeout:16000}).toBeGreaterThan(0);
  await lab.locator("#sqs-policy").click();
  await expect.poll(async () => Number(await lab.locator("#sqs-sns-dlq").innerText()), {timeout:12000}).toBeGreaterThan(0);
  await page.locator("#cap-inspect-failures").click();
  await page.locator("#ob-protocol-sqs > summary").click();
  await expect(lab.locator("#sqs-policy")).toHaveAttribute("aria-pressed", "true");
  await expect(lab.locator("#sqs-visibility")).toHaveValue("1");
  await page.reload();
  await page.locator(".phx-connected #ob-protocol-sqs > summary").click();
  await expect(lab.locator("#sqs-handler")).toHaveAttribute("aria-pressed","true");
});

test("assinatura exata e padrão recebem o mesmo ID, reconectar Redis não recua", async ({ page }) => {
  await page.goto(base + "/capacidade?servico=redis");
  const lab = page.locator(".phx-connected #live-redis");
  const first = lab.locator("#redis-client-1");
  const overlapped = first.locator('[data-k="overlap"]');
  await lab.locator("#redis-mode-1").selectOption("both");
  await expect.poll(async () => Number(await overlapped.innerText())).toBeGreaterThan(0);
  await expect(lab.locator(".redis-wire")).toContainText("message + pmessage");
  await first.getByRole("button", {name:"Desconectar assinante 1"}).click();
  const missed = first.locator('[data-k="missed"]');
  await expect.poll(async () => Number(await missed.innerText())).toBeGreaterThan(0);
  await first.getByRole("button", {name:"Reconectar assinante 1"}).click();
  await expect(lab.locator(".redis-wire")).toContainText("message + pmessage");
  const gap = await missed.innerText();
  const count = Number(await overlapped.innerText());
  await expect.poll(async () => Number(await overlapped.innerText())).toBeGreaterThan(count);
  await expect(missed).toHaveText(gap);
});

test("o heartbeat estende o mesmo recibo SQS e o gráfico mantém o primeiro prazo", async ({page})=>{
  await page.goto(base+"/capacidade?servico=sqs&ensaio=corrida-de-recibos#live-sqs");
  const lab=page.locator(".phx-connected #live-sqs");
  await lab.locator("#sqs-heartbeat").click();
  await expect(lab.locator("#sqs-heartbeat")).toHaveAttribute("aria-pressed","true");
  await expect(lab.locator("#sqs-receipts-chart")).toContainText("prazo original", {timeout:16000});
  await expect(lab.locator("#sqs-status")).toHaveText("Excluída", {timeout:10000});
  await expect(lab.locator("#sqs-receives")).toHaveText("1");
  await expect(lab.locator("#sqs-effects")).toHaveText("1");
});

test("mudar de bancada no ponto de leitura conserva histórico, fonte e a configuração ao voltar", async ({page}) => {
  await page.goto(base + "/capacidade?servico=kafka&historico=variacao#cap-live-bench");
  await page.locator(".phx-connected #cap-play").click();
  const published = await page.locator("#cap-published").textContent();
  const nav = page.getByRole("navigation",{name:"Escolher protocolo na bancada ao vivo"});
  await expect(nav.getByRole("link")).toHaveCount(5);
  await nav.locator("#bn-rabbitmq").click();
  await expect(page).toHaveURL(/servico=rabbitmq&historico=variacao#cap-live-bench/);
  await page.locator("#rb-section-dlx").click();
  await page.locator("#rd-destination").selectOption("unbound");
  await page.locator("#bn-recipes-rabbitmq summary").click();
  await expect(page.locator("#bn-recipes-rabbitmq")).toContainText("O destino do DLX caiu");
  await nav.locator("#bn-mongo").click();
  await expect(page.locator("#live-mongo h2")).toHaveText("Cursores e retomada");
  await nav.locator("#bn-rabbitmq").click();
  await expect(page.locator("#rd-destination")).toHaveValue("unbound");
  await expect(page.locator("#cap-play")).toHaveAttribute("aria-pressed","false");
  await expect(page.locator("#cap-published")).toHaveText(published);
});
