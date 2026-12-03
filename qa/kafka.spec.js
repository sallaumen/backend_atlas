import { expect, test } from "playwright/test";

const url = "/labs/mensageria/capacidade?servico=kafka";

test("quota por broker entrega quatro, oito e quatro sem trocar as partições", async ({ page }) => {
  await page.goto(url);
  const origin = page.locator(".phx-connected #cap-play");
  await origin.click();
  await expect(origin).toHaveAttribute("aria-pressed","false");
  const opened = page.waitForEvent("popup");
  await page.locator("#cap-open-bandwidth").click();
  const experiment = await opened;
  try {
    await expect(experiment.locator(".phx-connected #cap-fetch-kib")).toHaveValue("4");
    await expect(experiment.locator("#cap-brokers")).toHaveValue("1");
    const done = experiment.locator('#cap-row-kafka [data-reading=consumed]');
    await expect(done).toHaveText("4");
    await experiment.locator("#cap-brokers").selectOption("2");
    await expect(done).toHaveText("8");
    await expect(experiment.locator("#cap-fetch-ceiling")).toHaveText("8 IDs/s");
    await expect(experiment.locator('[data-fetch-broker="2"]')).toContainText("4");
    await experiment.locator("#cap-routing").selectOption("hot");
    await expect(experiment.locator('#cap-row-kafka')).toContainText("sustentável 4/s");
    await expect(done).toHaveText("4", {timeout:12000});
    await expect(experiment.locator("#cap-partitions")).toHaveValue("4");
    await expect(experiment).not.toHaveURL(/ensaio=/);
    await experiment.reload();
    await expect(experiment.locator(".phx-connected #cap-brokers")).toHaveValue("2");
    await expect(experiment.locator("#cap-routing")).toHaveValue("hot");
  } finally { await experiment.close(); }
  await expect(origin).toHaveAttribute("aria-pressed", "false");
});

test("a réplica reconectada só volta ao ISR quando seu disco alcança o líder", async ({page}) => {
  await page.goto(url + "&ensaio=replica-atrasada#cap-copy-grid");
  const follower=page.locator(".phx-connected #kcopy-p0-b2");
  await expect(follower).toHaveAttribute("data-copy","synced");
  await page.locator("#cap-toggle-broker-2").click();
  await expect(follower).toHaveAttribute("data-copy","offline");
  await expect(follower).toContainText(/\d+ atrás/);
  await page.locator("#cap-toggle-broker-2").click();
  await expect(follower).toHaveAttribute("data-copy","catching");
  const readLag = async () => Number((await follower.innerText()).match(/(\d+) atrás/)?.[1] || 0);
  const initial=await readLag();
  await expect.poll(readLag).toBeGreaterThan(initial);
  const source=page.locator("#cap-producer-rate");
  await source.focus();
  await source.press("Home");
  await expect(source).toHaveValue("0");
  await expect(follower).toHaveAttribute("data-copy","synced",{timeout:18000});
  await page.locator("#cap-toggle-broker-1").click();
  await expect(follower).toHaveAttribute("data-copy","leader");
});

test("o histórico conserva duas intervenções do mesmo segundo e a mudança de líder", async ({page}) => {
  await page.goto(url + "&ensaio=eleicao-e-isr#cap-cluster");
  await page.locator(".phx-connected #cap-play").click();
  const journal = page.locator("#cap-kafka-incidents");
  await journal.locator("summary").click();
  await expect(journal).toContainText("Aguardando a primeira mudança");
  const toggle = page.locator("#cap-toggle-broker-1");
  await toggle.click();
  await expect(journal.locator("#ki-event-1")).toContainText("líder B1 → líder B2");
  await expect(journal.locator("#ki-event-1")).toContainText("escrita bloqueada");
  await toggle.click();
  await expect(journal.locator("#ki-event-2")).toContainText("escrita liberada");
  const times = journal.locator("time");
  expect(await times.nth(1).textContent()).toBe(await times.nth(0).textContent());
  await page.reload();
  await page.locator(".phx-connected #cap-kafka-incidents summary").click();
  await expect(journal.locator("ol > li")).toHaveCount(2);
  await expect(journal.locator("ol > li").first()).toContainText("B1 religado");
});

test("prever três clusters conserva a fonte e expõe a concentração do terceiro broker", async ({page}) => {
  await page.goto(url + "&ensaio=banda#cap-kafka-budget");
  const table = page.locator(".phx-connected #kf-forecast");
  await table.locator("summary").click();
  await expect(table.locator("#kf-projected-1")).toHaveText("4");
  await expect(table.locator("#kf-projected-2")).toHaveText("8");
  await expect(table.locator("#kf-projected-3")).toHaveText("8");
  await expect(table).toContainText("2 · 1 · 1");
  await expect(page.locator("#cap-brokers")).toHaveValue("1");
  await page.locator("#cap-routing").selectOption("hot");
  await expect(table.locator("#kf-projected-3")).toHaveText("4");
  await expect(table).toContainText("1 · 0 · 0");
});

test("desligar no detalhe de B2 conserva a eleição junto do broker que caiu", async ({page}) => {
  await page.goto(url + "&historico=variacao#cap-broker-2");
  const broker = page.locator(".phx-connected #cap-broker-2");
  const action = broker.locator("#cap-map-toggle-2");
  await action.click();
  await expect(broker).toHaveAttribute("data-online","false");
  await expect(action).toHaveAccessibleName("Religar broker 2 no mapa");
  await expect(broker.locator("#ki-broker-2")).toContainText("líder B2 → líder B3");
  await expect(page.locator("#cap-toggle-broker-2")).toHaveAccessibleName("Religar broker 2");
  await action.click();
  await expect(broker.locator("#ki-broker-2")).toContainText("B2 religado");
});
