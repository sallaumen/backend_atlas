import {expect, test} from "playwright/test";

test("a mesa reúne cinco protocolos, mantém os cortes e volta à matriz de referência", async ({page}) => {
  await page.goto("/labs/mensageria/capacidade?servico=rabbitmq&historico=variacao");
  await page.locator(".phx-connected #cap-to-protocols").click();
  const table = page.locator(".cpt-table");
  await expect(table.locator("tbody tr")).toHaveCount(5);
  await expect(table.locator("[data-protocol-metric]")).toHaveCount(15);
  await expect(table.locator("#cap-row-rabbitmq")).toContainText("Fila com quórum");
  await page.locator("#cap-play").click();
  const time = await page.locator("#cap-second").textContent();
  await page.locator("#rb-replica-1").click();
  await page.locator("#rb-replica-2").click();
  await expect(table.locator("#cap-row-rabbitmq")).toContainText("Fila sem quórum");
  await table.locator("#cap-row-kafka a").click();
  await expect(page).toHaveURL(/servico=kafka&historico=variacao&leitura=protocolos/);
  await page.locator("#cap-toggle-broker-1").click();
  await expect(table.locator("#cap-row-kafka")).toContainText("Cluster com broker desligado");
  await expect(table.locator("#cap-row-rabbitmq")).toContainText("Fila sem quórum");
  await page.reload();
  await expect(page.locator(".phx-connected .cpt-table #cap-row-rabbitmq")).toContainText("Fila sem quórum");
  await page.locator("#cap-to-reference").click();
  await expect(page.locator("#cap-history-change")).toHaveAttribute("aria-current","true");
  await expect(page.locator("#cap-second")).toHaveText(time);
  await page.goBack();
  await expect(table.locator("#cap-row-rabbitmq")).toContainText("Fila sem quórum");
  await page.goForward();
  await expect(page.locator("#cap-history-change")).toHaveAttribute("aria-current","true");
});

test("mudar de leitura pelo teclado preserva o ponto de estudo em 320 px", async ({page}) => {
  await page.setViewportSize({width:320,height:780});
  await page.goto("/labs/mensageria/capacidade?servico=rabbitmq");
  const forward=page.locator(".phx-connected #cap-to-protocols");
  await forward.focus(); await forward.press("Enter");
  await expect(page.locator("#cpt-title")).toBeFocused();
  await page.keyboard.press("Tab");
  const back=page.locator("#cap-to-reference");
  await expect(back).toBeFocused();
  await back.press("Enter");
  await expect(page.locator("#cap-matrix-title")).toBeFocused();
  await page.keyboard.press("Tab");
  expect(await page.evaluate(()=>!!document.activeElement.closest("#cap-services"))).toBe(true);
});
