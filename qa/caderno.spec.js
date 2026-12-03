import {expect, test} from "playwright/test";

test("caderno corrige previsões e inicia o experimento com o confirm armado antes do primeiro tick", async ({page}) => {
  await page.goto("/caderno.html#protocolos");
  const challenge = page.locator('[data-question="confirm"]');
  await challenge.getByRole("button", {name:"Conferir previsão"}).click();
  await expect(challenge.getByRole("status")).toContainText("Escolha");
  await challenge.locator('input[value=a]').check();
  await challenge.getByRole("button").click();
  await expect(challenge.getByRole("status")).toContainText("produtor");
  await challenge.locator('input[value=b]').check();
  await challenge.getByRole("button").click();
  await expect(challenge.locator("details")).toHaveAttribute("open", "");
  const opened = page.waitForEvent("popup");
  await challenge.locator(".book-run").click();
  const exercise = await opened;
  try {
    await expect(exercise.locator(".phx-connected #study-instructions")).toContainText("dois envelopes");
    await expect(exercise.locator("#live-rabbitmq")).toContainText("M001", {timeout:8000});
    await expect(exercise).not.toHaveURL(/ensaio=/);
    await exercise.reload();
    await expect(exercise.locator(".phx-connected #study-instructions")).toContainText("dois envelopes");
  } finally { await exercise.close(); }
});

test("guia oferece experiências específicas para cinco serviços e preserva o laboratório de origem", async ({page}) => {
  await page.goto("/labs/mensageria/comparar?tab=guide");
  const play = page.locator(".phx-connected #cap-play");
  await play.click();
  const examples = {
    rabbitmq: ["confirm-perdido", "prefetch-sem-ack", "leitor-lento", "dlx-indisponivel", "queda-do-no"],
    kafka: ["banda", "eleicao-e-isr", "replica-atrasada", "tres-brokers"],
    mongo: ["janela-do-oplog", "colecao-recriada"],
    redis: ["canal-e-padrao", "socket-lento"],
    sqs: ["corrida-de-recibos", "grupos-fifo"],
  };
  for (const [service, slugs] of Object.entries(examples)) {
    await page.locator("#guide-pick-" + service).click();
    for (const slug of slugs) {
      await expect(page.locator(`.guide-recipes a[href*="servico=${service}&ensaio=${slug}#"]`)).toHaveCount(1);
    }
    await expect(page.locator(`.guide-recipes a:not([href*="servico=${service}&ensaio="])`)).toHaveCount(0);
  }
  await expect(play).toHaveAttribute("aria-pressed","false");
});

test("a previsão separa a leitura de dez da entrada sustentável de oito e abre um caso reproduzível", async ({page}) => {
  await page.goto("/caderno.html?caso=skew#protocolos");
  const select = page.locator("#prediction-case");
  const question = page.locator('[data-question="skew"]');
  await expect(question).toBeVisible();
  await question.locator('[value="b"]').check();
  await question.getByRole("button").click();
  await expect(question.getByRole("status")).toContainText("metade");
  await question.locator('[value="a"]').check();
  await question.getByRole("button").click();
  await expect(question.locator("details")).toHaveAttribute("open","");
  const opening = page.waitForEvent("popup");
  await question.locator(".book-run").click();
  const lab = await opening;
  try {
    await expect(lab.locator(".phx-connected #cap-row-kafka [data-reading=consumed]")).toHaveText("10");
    await expect(lab.locator("#cap-row-kafka [data-reading=delta]")).toHaveText("+2");
    await expect(lab.locator("#cap-row-kafka")).toContainText("sustentável 8/s");
  } finally { await lab.close(); }
  await select.selectOption("dlx");
  await page.reload();
  const dlx = page.locator('[data-question="dlx"]');
  await expect(dlx).toBeVisible();
  await dlx.locator('[value="c"]').check();
  await dlx.getByRole("button").click();
  await expect(dlx.locator("details")).toHaveAttribute("open","");
});
