import { expect, test } from "playwright/test";

const room = "/labs/mensageria/capacidade?servico=sqs";

async function play(control, on) {
  if (await control.getAttribute("aria-pressed") !== String(on)) await control.click();
  await expect(control).toHaveAttribute("aria-pressed", String(on));
}

test("A fica invisível, B avança e a mesma cabeça é reentregue após o prazo FIFO", async ({ page }) => {
  await page.goto(room);
  const source = page.locator(".phx-connected #cap-play");
  await play(source, false);
  await page.locator("#cap-reset").click();
  await expect(page.locator("#cap-second")).toHaveText("0");

  const fifo = page.locator("#sqs-fifo");
  const a = fifo.locator("#sqs-fifo-group-a");
  const b = fifo.locator("#sqs-fifo-group-b");
  const cut = fifo.locator("#sqs-fifo-cut");
  const trace = fifo.locator("#sqs-fifo-cut-trace");
  await cut.click();
  await expect(cut).toHaveAttribute("aria-pressed", "true");
  await play(source, true);

  await expect(trace).toHaveAttribute("data-id", "1");
  await expect(a).toHaveAttribute("data-head", "1");
  await expect(a).toContainText("invisível até t = 4 s");
  await expect.poll(async () => Number(await b.getAttribute("data-deleted"))).toBeGreaterThanOrEqual(4);
  await expect(a).toHaveAttribute("data-redeliveries", "0");

  await expect(trace).toContainText("reentregue e excluído em t = 4 s");
  await expect(a).toHaveAttribute("data-redeliveries", "1");
  await expect(fifo.locator("#sqs-fifo-two [data-k='rate']")).toHaveText("4");
  await expect(fifo.locator("#sqs-fifo-one [data-k='rate']")).toHaveText("2");

  await play(source, false);
  await fifo.locator("#sqs-fifo-one").click();
  await expect(fifo.locator("#sqs-fifo-inspection")).toHaveAttribute("data-case","one");
  await expect(b).toHaveCount(0);
  const admitted = await fifo.locator("#sqs-fifo-offered").innerText();
  const deleted = await fifo.locator("#sqs-fifo-deleted").innerText();
  const pending = await fifo.locator("#sqs-fifo-pending").innerText();
  expect(Number(deleted) + Number(pending)).toBe(Number(admitted));
  await page.reload();
  await expect(page.locator(".phx-connected #sqs-fifo-inspection")).toHaveAttribute("data-case","one");
  await expect(fifo.locator("#sqs-fifo-deleted")).toHaveText(deleted);
  await expect(trace).toHaveAttribute("data-id", "1");
});

test("o controle de leitores limita os dois ensaios e a bancada cabe em 390 px", async ({ page }) => {
  await page.setViewportSize({width:390, height:840});
  await page.goto(room);
  const fifo = page.locator(".phx-connected #sqs-fifo");
  const two = fifo.locator("#sqs-fifo-two [data-k='rate']");
  await expect(two).toHaveText("4", {timeout:8000});
  await page.locator("#cap-workers").selectOption("1");
  await expect(two).toHaveText("2");
  await page.locator("#sqs-standard").getByRole("link", {name:"Ver grupos FIFO"}).click();
  await expect(page).toHaveURL(/#sqs-fifo$/);

  for (const part of [fifo, fifo.locator(".fifo-cases"), fifo.locator(".fifo-inspection")]) {
    const fits = await part.evaluate(el => el.scrollWidth <= el.clientWidth + 1 &&
      el.getBoundingClientRect().right <= document.documentElement.clientWidth + 1);
    expect(fits).toBe(true);
  }
  await fifo.locator("#sqs-fifo-scope > summary").click();
  await expect(fifo.locator("#sqs-fifo-parallel")).toHaveText("1");
});

test("as duas cabeças do mesmo corte e o pico gravado permanecem independentes", async ({ page }) => {
  await page.goto(room);
  const source = page.locator(".phx-connected #cap-play");
  await play(source, false);
  await page.locator("#cap-reset").click();
  await expect(page.locator("#cap-second")).toHaveText("0");
  await play(source, true);
  const fifo = page.locator("#sqs-fifo");
  await expect(fifo.locator("#sqs-fifo-parallel")).toHaveText("2");
  await play(source, false);
  await page.locator("#cap-workers").selectOption("1");
  await expect(fifo.locator(".fifo-parallel")).toContainText(/2\s+de 2 leitores/);

  const twoHead = await fifo.locator("#sqs-fifo-group-a").getAttribute("data-head");
  await fifo.locator("#sqs-fifo-one").click();
  await expect(fifo.locator("#sqs-fifo-one")).toHaveAttribute("aria-pressed", "true");
  const oneHead = await fifo.locator("#sqs-fifo-group-a").getAttribute("data-head");
  expect(oneHead).not.toBe(twoHead);
  await fifo.locator("#sqs-fifo-cut").click();
  const one = fifo.locator("#sqs-fifo-target-one");
  const two = fifo.locator("#sqs-fifo-target-two");
  await expect(one).toHaveAttribute("data-phase","armed");
  await expect(one).toHaveAttribute("data-id", oneHead);
  await expect(two).toHaveAttribute("data-id", twoHead);
  await play(source, true);
  await expect(one).toHaveAttribute("data-phase","cut");
  await expect(two).toHaveAttribute("data-phase","cut");
  await expect(one).toHaveAttribute("data-id", oneHead);
  await expect(two).toHaveAttribute("data-id", twoHead);
});

test("duas tentativas de A mostram a reentrega mesmo antes da primeira exclusão", async ({page}) => {
  await page.goto(room);
  const source = page.locator(".phx-connected #cap-play");
  await play(source, false);
  await page.locator("#cap-reset").click();
  await expect(page.locator("#cap-second")).toHaveText("0");

  const fifo = page.locator("#sqs-fifo");
  const button = fifo.locator("#sqs-fifo-cut");
  const a = fifo.locator("#sqs-fifo-group-a");
  await button.click();
  await play(source, true);
  await expect(fifo.locator("#sqs-fifo-target-two")).toHaveAttribute("data-phase", "cut");
  await button.click();
  await expect(fifo.locator("#sqs-fifo-target-two")).toHaveAttribute("data-phase", "armed");
  await expect(a.locator('[data-k="redeliveries"]')).toHaveText("1", {timeout:8000});
  await expect(a.locator('[data-k="receives"]')).toHaveText("2");
  await expect(a.locator('[data-k="deletes"]')).toHaveText("0");
  await expect(a.locator('[data-k="redeliveries"]')).toBeVisible();
  await expect(fifo.locator("#sqs-fifo-target-two")).toContainText("corte em t = 4 s");
});

test("a receita FIFO arma a primeira cabeça antes de chegar M001", async ({ page }) => {
  await page.goto("/labs/mensageria/capacidade?servico=sqs&ensaio=grupos-fifo#sqs-fifo");
  await expect(page.locator(".phx-connected #study-instructions")).toContainText("Um grupo espera");
  await expect.poll(() => page.locator("#sqs-fifo").evaluate(section => {
    const transport = document.querySelector(".cap-room > .cap-transport");
    const top = section.getBoundingClientRect().top;
    return top >= transport.getBoundingClientRect().bottom - 1 && top < window.innerHeight;
  })).toBe(true);
  const trace = page.locator("#sqs-fifo-cut-trace");
  await expect(trace).toHaveAttribute("data-id", "1");
  await expect(trace).toContainText("reentregue e excluído em t = 4 s");
  await expect(page.locator("#sqs-fifo-group-a")).toHaveAttribute("data-redeliveries", "1");
  await expect.poll(async () => Number(await page.locator("#sqs-fifo-group-b").getAttribute("data-deleted"))).toBeGreaterThan(0);
});
