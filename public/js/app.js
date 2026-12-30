import { chapters, levels } from './chapters/index.js';
import { esc, javaBlock, mountLab, mountQuiz, progress, tape } from './core.js';
import { partitionFor } from './kafka.js';

const $ = id => document.getElementById(id);
const main = $('main'), nav = $('nav'), menu = $('menu');
let cleanup = [];

const chapterHtml = (c, i) => {
  const next = chapters[i + 1];
  return `<article class="chapter">
    <header><h1>${esc(c.title)}</h1><p class="lead">${c.lead}</p></header>
    <section>${c.intro}</section>
    ${c.lab ? '<div class="stage" id="lab"></div>' : ''}
    ${c.body ? `<section>${c.body}</section>` : ''}
    ${c.custom ? '<div id="custom"></div>' : ''}
    ${c.java?.length ? `<section><h2>In Java</h2>${c.java.map(j => `<p>${j.text}</p>${javaBlock(j)}`).join('')}</section>` : ''}
    ${c.settings?.length ? `<section><h2>Settings that matter</h2><dl class="settings">${c.settings.map(([name, def, text]) =>
      `<div><dt><code>${name}</code><span>${def}</span></dt><dd>${text}</dd></div>`).join('')}</dl></section>` : ''}
    ${c.edges?.length ? `<section><h2>Edge cases and interview traps</h2>${c.edges.map(([q, a]) =>
      `<details><summary>${q}</summary><div>${a}</div></details>`).join('')}</section>` : ''}
    <section><h2>Check yourself</h2><div class="quiz" id="quiz"></div></section>
    <div class="next">${next ? `<span>Next: ${esc(next.title)}</span><a class="btn page" href="#${next.id}">Continue</a>`
      : '<span>That was the last chapter.</span><a class="btn page" href="#home">See your progress</a>'}</div>
  </article>`;
};

function drawNav() {
  const here = location.hash.slice(1);
  nav.innerHTML = levels.map(l => `<h2>${esc(l.title)}</h2>${l.chapters.map(c =>
    `<a href="#${c.id}"${c.id === here ? ' aria-current="page"' : ''}><span class="dot ${progress.of(c)}"></span>${esc(c.title)}</a>`).join('')}`).join('');
}

function home() {
  const first = chapters.find(c => progress.of(c) !== 'done');
  const started = chapters.some(c => progress.of(c) !== 'none');
  main.innerHTML = `<div class="hero"><h1>See how Kafka works, one record at a time</h1>
    <p>${chapters.length} chapters, from your first record to a senior design interview. In each one you break something in a simulation, then see the Java, the settings and the interview questions behind it.</p>
    <a class="btn" href="#${(first ?? chapters[0]).id}">${!started ? 'Start with the log' : first ? `Continue: ${esc(first.title)}` : 'Go through it again'}</a>
    <div class="tapes" id="live" aria-hidden="true"></div></div>
    <div class="path">${levels.map(l => `<h2>${esc(l.title)}</h2><p>${esc(l.blurb)}</p><ol>${l.chapters.map(c =>
      `<li><a href="#${c.id}"><span class="dot ${progress.of(c)}"></span><span><b>${esc(c.title)}</b><span>${esc(c.blurb)}</span></span></a></li>`).join('')}</ol>`).join('')}</div>`;

  // The picture on the first screen is a running topic, with real key hashing.
  const keys = ['anna', 'ben', 'cleo', 'dan', 'eva', 'finn'], lanes = [[], [], []];
  const live = $('live');
  let n = 0, read = [0, 0, 0];
  const add = () => {
    const c = (n * 7 + (n >> 2)) % keys.length, p = partitionFor(keys[c], 3), lane = lanes[p];
    lane.push({ o: (lane.at(-1)?.o ?? -1) + 1, t: keys[c][0].toUpperCase(), c, cls: 'new' });
    n++;
    if (n % 2) read = read.map((r, i) => Math.min(r + 1 + (i === p), lanes[i].length));
  };
  const draw = () => {
    live.innerHTML = lanes.map((lane, p) => tape(`P${p}`, lane.map((r, i) => ({ ...r, cls: i < read[p] ? 'dim' : r.cls })).slice(-22), { end: true })).join('');
    live.querySelectorAll('.cells').forEach(c => { c.scrollLeft = c.scrollWidth; });
    lanes.forEach(l => l.forEach(r => { r.cls = ''; }));
  };
  for (let i = 0; i < 40; i++) add();
  draw();
  if (!matchMedia('(prefers-reduced-motion:reduce)').matches) {
    const t = setInterval(() => { if (!document.hidden && scrollY < 700) { add(); draw(); } }, 850);
    cleanup.push(() => clearInterval(t));
  }
}

function route() {
  cleanup.forEach(f => f());
  cleanup = [];
  close();
  const i = chapters.findIndex(c => c.id === location.hash.slice(1)), c = chapters[i];
  if (!c) { $('where').textContent = ''; home(); }
  else {
    $('where').textContent = `${i + 1} of ${chapters.length}`;
    main.innerHTML = chapterHtml(c, i);
    if (c.lab) cleanup.push(mountLab($('lab'), c.lab, c.id));
    if (c.custom) cleanup.push(c.custom($('custom')) ?? (() => {}));
    mountQuiz($('quiz'), c);
  }
  drawNav();
  scrollTo(0, 0);
}

function close() { nav.classList.remove('open'); menu.setAttribute('aria-expanded', 'false'); menu.textContent = 'Chapters'; document.body.style.overflow = ''; }
menu.addEventListener('click', () => {
  if (nav.classList.contains('open')) return close();
  nav.classList.add('open');
  menu.setAttribute('aria-expanded', 'true');
  menu.textContent = 'Close';
  document.body.style.overflow = 'hidden';
});
nav.addEventListener('click', e => { if (e.target.closest('a')) close(); });
addEventListener('keydown', e => { if (e.key === 'Escape') close(); });
addEventListener('hashchange', route);
addEventListener('progress', drawNav);
route();
