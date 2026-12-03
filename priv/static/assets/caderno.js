// A paper copy opened from disk can hand a lab link back to the standard local server.
if (window.location.protocol === "file:") {
  for (const link of document.querySelectorAll('a[href="/"], a[href^="/labs/"]')) {
    link.href = new URL(link.getAttribute("href"), "http://127.0.0.1:4127").href;
  }
}

// Mark the chapter at the top of the reading column, including when entering by anchor.
const chapterLinks = [...document.querySelectorAll(".book-index a")];
const chapters = chapterLinks.map(link => document.getElementById(link.hash.slice(1)));
let frame = 0;

function markChapter() {
  frame = 0;
  let active = 0;
  const readingLine = Math.min(160, window.innerHeight * 0.28);
  chapters.forEach((chapter, index) => {
    if (chapter.getBoundingClientRect().top <= readingLine) active = index;
  });
  if (Math.ceil(window.scrollY + window.innerHeight) >= document.documentElement.scrollHeight) {
    active = chapters.length - 1;
  }
  chapterLinks.forEach((link, index) => {
    if (index === active) link.setAttribute("aria-current", "location");
    else link.removeAttribute("aria-current");
  });
}

function scheduleReading() {
  if (!frame) frame = window.requestAnimationFrame(markChapter);
}

window.addEventListener("scroll", scheduleReading, { passive: true });
window.addEventListener("resize", scheduleReading);
window.addEventListener("pageshow", scheduleReading);
document.fonts.ready.then(scheduleReading);

const predictions = {
  confirm: { correct: "b", hints: {
    a: "Observe quem repetiu a operação. Foi o produtor que publicou outro envelope.",
    c: "O ID de negócio é estável, mas duas gravações já chegaram à fila.",
  }},
  dlx: { correct: "c", hints: {
    a: "O destino gravou o primeiro envio. O que ele observa quando a origem repete esse ID?",
    b: "O que ainda estava na origem padrão depois do corte inicial?",
  }},
  skew: { correct: "a", hints: {
    b: "Com entrada de 10/s, B1 receberia metade. Compare essa carga com sua cota de 4/s.",
    c: "Some as leituras efetivas dos três brokers com a fonte oferecendo 12/s.",
  }},
  isr: { correct: "a", hints: {
    b: "Compare o ISR exigido para uma nova escrita nas duas partições.",
    c: "Veja qual operação precisa do ISR mínimo para receber a confirmação.",
  }},
};

for (const exercise of document.querySelectorAll("[data-question]")) {
  const form = exercise.querySelector("form");
  const result = exercise.querySelector(".prediction-result");
  const proof = exercise.querySelector(".prediction-proof");
  const question = predictions[exercise.dataset.question];
  form.addEventListener("submit", event => {
    event.preventDefault();
    const answer = new FormData(form).get("answer");
    if (!answer) {
      result.textContent = "Escolha uma previsão para conferir.";
      form.querySelector("input").focus();
      return;
    }
    const correct = answer === question.correct;
    result.dataset.correct = String(correct);
    result.textContent = correct ? "Essa leitura corresponde ao modelo." : question.hints[answer];
    proof.open = correct;
  });
}

const casePicker = document.querySelector("#prediction-case");
if (casePicker) {
  const articles = [...document.querySelectorAll("[data-question]")];
  const showCase = () => {
    for (const article of articles) article.hidden = article.dataset.question !== casePicker.value;
  };
  const locationUrl = new URL(window.location.href);
  const initial = locationUrl.searchParams.get("caso");
  if (articles.some(article => article.dataset.question === initial)) casePicker.value = initial;
  showCase();
  casePicker.closest("div").hidden = false;
  casePicker.addEventListener("change", () => {
    showCase();
    if (location.protocol !== "file:") {
      const updated = new URL(window.location.href);
      updated.searchParams.set("caso", casePicker.value);
      window.history.replaceState(null, "", updated);
    }
  });
}
