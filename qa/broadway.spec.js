import { test, expect } from "playwright/test";

// Optional dedicated Phoenix instances. Without these URLs the suite uses the shared QA host.
const origins = { rabbitmq: process.env.ATLAS_RABBITMQ_URL || "", kafka: process.env.ATLAS_KAFKA_URL || "" };

for (const study of [
  { title: "RabbitMQ", slug: "rabbitmq", otherSlug: "kafka", other: /Kafka|brod\./i, adapter: "BroadwayRabbitMQ.Producer", console: /Open RabbitMQ dead-letter queue/ },
  { title: "Kafka", slug: "kafka", otherSlug: "rabbitmq", other: /RabbitMQ|AMQP\./i, adapter: "BroadwayKafka.Producer", console: /Open Kafka consumer group/ },
]) {
  test(study.title + " · publicação, reparo e leitura do código isolado", async ({ page }) => {
    test.skip(process.env.ATLAS_BROADWAY_QA !== "1", "Requer os workers do laboratório.");
    await page.goto(origins[study.slug] + "/labs/mensageria/brokers/broadway");
    await page.getByRole("link", { name: "Open " + study.title + " lab" }).click();
    await expect(page.getByRole("heading", { name: study.title + " consumer" })).toBeVisible();
    await expect(page.locator("#workspace")).not.toContainText(study.other);
    await expect(page.locator("#bw-repeat")).toBeDisabled();

    await page.locator("#bw-publish").click();
    const effects = page.locator("#bw-effect strong");
    await expect(effects).toHaveText(["8", "8"], { timeout: 30_000 });
    const run = await page.locator(".br-card header code").textContent();
    await expect(page).toHaveURL(new RegExp("/" + study.slug + "\\?run=" + run));
    await page.reload();
    await expect(effects).toHaveText(["8", "8"]);
    await expect(page.locator(".bw-errors")).toContainText("invalid_units");

    const lastBatch = page.locator(".bw-table tbody tr td").first();
    const before = await lastBatch.textContent();
    await page.locator("#bw-repeat").click();
    await expect(page.getByText("10 publications confirmed", { exact: true })).toBeVisible();
    await expect(lastBatch).not.toHaveText(before);
    await expect(effects).toHaveText(["8", "8"]);
    await page.locator("#bw-repair").click();
    await expect(effects).toHaveText(["9", "9"], { timeout: 15_000 });
    const repaired = await lastBatch.textContent();
    await page.locator("#bw-repair").click();
    await expect(lastBatch).not.toHaveText(repaired, { timeout: 15_000 });
    await expect(effects).toHaveText(["9", "9"]);
    await expect(page.getByRole("link", { name: study.console })).toBeVisible();

    await page.setViewportSize({ width: 390, height: 844 });
    await expect(page.locator("#codigo details[open] summary")).toHaveText("Broadway consumer");
    await expect(page.locator("details[open] pre")).toContainText(study.adapter);
    await expect(page.locator("#codigo")).not.toContainText(study.other);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBeTruthy();

    // A leitura começa em “—” e só vira zero após a consulta real ao banco.
    await page.goto(origins[study.otherSlug] + "/labs/mensageria/brokers/broadway/" + study.otherSlug + "?run=" + run);
    await expect(page.locator("#bw-effect strong")).toHaveText(["0", "0"]);

  });
}
