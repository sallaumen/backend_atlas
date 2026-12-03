import { test, expect } from "playwright/test";

test("invalidate retido pede startAfter; o mesmo token expirado exige nova observação", async ({ page }) => {
  await page.goto("/labs/mensageria/capacidade?servico=mongo&ensaio=colecao-recriada#mongo-collection");
  const clock = page.locator(".phx-connected #cap-play");
  const cursor = n => page.locator("#mongo-cursor-" + n);
  await expect(page.locator("#study-instructions")).toContainText("Mesmo nome, outra coleção");
  await expect(cursor(1)).toHaveAttribute("data-status", "invalidated");
  await clock.click();
  await expect(clock).toHaveAttribute("aria-pressed", "false");
  await expect(page.locator("#mongo-generation")).toContainText("Geração 2");
  await expect(page.locator("#mongo-retained-marker")).toHaveAttribute("data-retained", "true");
  await expect(cursor(1).locator("[data-mongo-checkpoint]")).toHaveText("I001");
  await expect(cursor(2).locator("[data-mongo-effects]")).toHaveText("0");
  await page.locator("#mongo-try-resume-1").click();
  await expect(cursor(1).locator("[data-mongo-attempt]")).toContainText("resumeAfter recusado");
  await page.locator("#mongo-link-1").click();
  await expect(cursor(1)).toHaveAttribute("data-status", "live");
  await expect(cursor(1).locator("[data-mongo-generation]")).toHaveText("G2");
  await page.locator("#mongo-limit-12").click();
  await clock.click();

  await expect(cursor(2).locator("[data-mongo-invalidation]")).toContainText("já saiu do oplog", {timeout: 10_000});
  await clock.click();
  await expect(clock).toHaveAttribute("aria-pressed", "false");
  await expect(cursor(1).locator("[data-mongo-checkpoint]")).toHaveText(/^T\d+/);
  await expect(cursor(2).locator("[data-mongo-checkpoint]")).toHaveText("I001");
  await expect(page.locator("#mongo-retained-marker")).toHaveAttribute("data-retained", "false");
  await page.locator("#mongo-link-2").click();
  await expect(cursor(2)).toHaveAttribute("data-status", "lost");
  await expect(cursor(2)).toContainText("startAfter não localizou");
  await page.locator("#mongo-link-2").click();
  await expect(cursor(2)).toHaveAttribute("data-status", "live");
  await expect(cursor(2)).toContainText("Posições puladas");
  await expect(cursor(2).locator("[data-mongo-effects]")).toHaveText("0");

  await page.reload();
  await expect(page.locator(".phx-connected #mongo-generation")).toContainText("Geração 2");
  await expect(cursor(2)).toContainText("Posições puladas");
});
