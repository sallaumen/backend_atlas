import { test, expect } from "playwright/test";

test("seguir o mesmo ID nos brokers locais, interromper e confirmar", async ({ page, request }) => {
  test.skip(process.env.ATLAS_BROKER_QA !== "1", "Requer a fila e o grupo de estudo disponíveis para o ensaio.");
  const management = process.env.ATLAS_RABBIT_HTTP || "http://127.0.0.1:15672";
  const queue = management + "/api/queues/atlas/atlas.pedidos";
  const password = process.env.ATLAS_RABBIT_PASSWORD || "atlas-local";
  const headers = { Authorization: "Basic " + Buffer.from("atlas:" + password).toString("base64") };
  const metric = async (field) => (await (await request.get(queue, { headers })).json())[field];

  await page.goto("/labs/mensageria/capacidade");
  await page.getByRole("link", { name: "Broker labs" }).click();
  await page.getByRole("link", { name: "Open manual bench" }).click();
  await expect(page.getByRole("heading", { name: "Brokers locais" })).toBeVisible();
  const rabbit = page.locator(".br-rabbit");
  const kafka = page.locator(".br-kafka");
  await expect(rabbit.locator(".br-reading strong")).toHaveText("0");
  await expect(kafka.locator(".br-reading strong")).toHaveCount(2);
  const end = Number(await kafka.locator(".br-reading strong").first().textContent());
  const progress = await kafka.locator(".br-reading strong").last().textContent();
  expect(progress === "—" ? 0 : Number(progress)).toBe(end);
  const order = "ensaio-" + Date.now();
  await page.locator("#br-order").fill(order);
  await page.locator("#br-publish").click();
  await expect(page.locator("#br-rabbit-log")).toContainText("Confirmado pelo broker");
  await expect(page.locator("#br-kafka-log")).toContainText("Gravado no log");
  const id = await page.locator("#br-rabbit-log code").first().textContent();
  await expect(page.locator("#br-kafka-log code").first()).toHaveText(id);

  await page.locator("#br-receive").click();
  await expect(page.locator("#br-held")).toContainText(order);
  await expect(page.locator("#br-held")).toContainText("redelivered=false");
  await expect.poll(() => metric("messages_unacknowledged"), { timeout: 16_000 }).toBe(1);
  await page.locator("#br-release").click();
  await expect(page.locator("#br-rabbit-log")).toContainText("Canal fechado sem ACK");
  await expect(rabbit.locator(".br-reading strong")).toHaveText("1");
  await page.locator("#br-receive").click();
  await expect(page.locator("#br-held")).toContainText("redelivered=true");
  await expect(page.locator("#br-held")).toContainText(id);
  await page.locator("#br-ack").click();
  await expect(page.locator("#br-rabbit-log")).toContainText("ACK enviado");
  await expect(rabbit.locator(".br-reading strong")).toHaveText("0");

  await page.locator("#br-interrupt").click();
  await expect(page.locator("#br-kafka-log li").first()).toContainText("saída sem commit");
  await expect(page.locator("#br-kafka-log li").first()).toContainText(id);
  await page.locator("#br-commit").click();
  await expect(page.locator("#br-kafka-log li").first()).toContainText("commit verificado");
  await expect(kafka.locator(".br-reading strong").last()).toHaveText(String(end + 1));
  await page.locator("#br-replay").click();
  await expect(page.locator("#br-kafka-log li").first()).toContainText(id);
  await expect(page.locator("#br-kafka-log li").first()).toContainText("Relido pelo offset");
  await expect(kafka.locator(".br-reading strong").last()).toHaveText(String(end + 1));

  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByText("Ver produtor e consumidor AMQP").click();
  await expect(rabbit.getByRole("link", { name: /RabbitMQ Management/ })).toHaveAttribute("href", /15672/);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBeTruthy();
});
