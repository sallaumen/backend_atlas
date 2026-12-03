import { test, expect } from "playwright/test";

test("ligar a primeira entrega divergente aos eventos do próprio ID e navegar entre ocorrências", async ({ page }) => {
  await page.goto("/labs/mensageria/comparar");
  await expect(page.locator(".phx-connected #ab-outcome")).toBeVisible();
  await page.getByRole("button", { name: "Manual", exact: true }).click();
  const reset = page.locator("#reset");
  if (await reset.isEnabled()) await reset.click();
  await expect(page.locator("#history-seek")).toHaveCount(0);

  const actions = ["Publicar", "Publicar", "Receber", "Aplicar efeito", "Confirmar", "Receber", "Aplicar efeito"];
  for (const [i, label] of actions.entries()) {
    if (label === "Publicar") await page.locator("#payload").fill("pedido." + (i + 1));
    await page.getByRole("button", { name: label, exact: true }).click();
    await expect(page.locator("#history-seek")).toHaveValue(String(i + 1));
  }

  await page.locator("#ab-outcome-metric").selectOption("deliveries");
  await expect(page.locator("#ab-revisit")).toContainText("ação 1");
  await page.locator("#ab-revisit").focus();
  await page.keyboard.press("Enter");
  await expect(page.locator("#trace-action-1")).toBeFocused();
  await expect(page.locator(".trace-row")).toHaveCount(7);

  await page.locator("#trace-filter-family").selectOption("efeito");
  await expect(page.locator(".trace-row")).toHaveCount(2);
  await page.locator("#trace-next-match").click();
  await expect(page.locator("#trace-action-4")).toBeFocused();
  await page.locator("#trace-filter-id").selectOption("2");
  await expect(page.locator(".trace-row")).toHaveCount(1);
  await expect(page.locator("#trace-action-7")).toContainText("M002");
  await page.locator("#trace-filter-family").selectOption("dlq");
  await expect(page.getByRole("heading", { name: "Nenhuma ação corresponde aos filtros" })).toBeVisible();
  await page.locator("#trace-clear").focus();
  await page.keyboard.press("Enter");
  await expect(page.locator("#trace-filter-id")).toBeFocused();
  await expect(page.locator(".trace-row")).toHaveCount(7);
});
