// Small building blocks shared by every chapter. See docs/adding-a-chapter.md.
import { snippets } from './snippets.js';

export const esc = s => String(s).replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);
export const plural = (n, word) => `${n.toLocaleString('en')} ${word}${n === 1 ? '' : 's'}`;

/* Progress lives in this browser only. */
const KEY = 'kafka-visualizer.v1';
let saved = {};
try { saved = JSON.parse(localStorage.getItem(KEY)) ?? {}; } catch { /* private mode */ }
export const progress = {
  get: (id, part) => saved[id]?.[part] ?? {},
  set(id, part, key, value) {
    ((saved[id] ??= {})[part] ??= {})[key] = value;
    try { localStorage.setItem(KEY, JSON.stringify(saved)); } catch { /* still works this visit */ }
    dispatchEvent(new Event('progress'));
  },
  of(chapter) {
    const tasks = Object.keys(this.get(chapter.id, 'tasks')).length;
    const quiz = Object.values(this.get(chapter.id, 'quiz')).filter(Boolean).length;
    const total = (chapter.lab?.tasks.length ?? 0) + chapter.quiz.length;
    return tasks + quiz >= total ? 'done' : tasks + quiz ? 'some' : 'none';
  },
};

/* ---- HTML helpers for lab views ---- */

/**
 * One partition drawn as a strip.
 * cells: [{ o: offset, t: text, c: colour 0-7, cls: 'new|dim|gone|wait|bad|ok', ptr: [{ t, c }] }]
 * end: true draws the empty slot where the next record goes; end: [{t,c}] also puts pointers under it.
 */
export function tape(label, cells, { end = false, next } = {}) {
  const ptrs = list => (list ?? []).map(p => `<em class="f${p.c}">${esc(p.t)}</em>`).join('');
  const li = cells.map(r => `<li class="rec c${r.c ?? 7} ${r.cls ?? ''}"><b>${esc(r.t ?? '')}</b><i>${r.o ?? ''}</i>${ptrs(r.ptr)}</li>`);
  if (end) li.push(`<li class="rec end"><b></b><i>${next ?? ''}</i>${ptrs(Array.isArray(end) ? end : [])}</li>`);
  return `<div class="tape"><span>${esc(label)}</span><ol class="cells">${li.join('')}</ol></div>`;
}
export const tapes = list => `<div class="tapes">${list.join('')}</div>`;
export const tag = (text, c) => `<span class="tag f${c}">${esc(text)}</span>`;
export const stats = list => `<div class="stats">${list.map(([v, l]) => `<div><b>${esc(v)}</b>${esc(l)}</div>`).join('')}</div>`;
export const card = (title, body, { c, cls = '' } = {}) =>
  `<div class="card ${cls}" ${c === undefined ? '' : `style="--who:var(--k${c})"`}><h3>${esc(title)}</h3>${body}</div>`;

/* ---- Controls. a = action name in lab.on, v = argument passed to it ---- */
export const btn = (a, label, { v = '', alt = false, off = false } = {}) =>
  `<button class="btn${alt ? ' alt' : ''}" data-a="${a}" data-v="${esc(v)}" data-k="${a}${esc(v)}"${off ? ' disabled' : ''}>${esc(label)}</button>`;
/** Sets s[name] to one of the options: [[value, label], ...] */
export const seg = (name, label, options, value, wide = true) =>
  `<div class="ctl${wide ? ' wide' : ''}" role="group" aria-label="${esc(label)}">${esc(label)}<div class="seg">${options.map(([v, l]) =>
    `<button data-set="${name}" data-v="${esc(v)}" data-k="${name}${esc(v)}" aria-pressed="${String(v) === String(value)}">${esc(l)}</button>`).join('')}</div></div>`;
/** Calls on[a](-1) or on[a](1) */
export const stepper = (a, label, value, min, max) =>
  `<div class="ctl">${esc(label)}<div class="stepper"><button data-a="${a}" data-v="-1" data-k="${a}-" aria-label="Fewer: ${esc(label)}"${value <= min ? ' disabled' : ''}>−</button><b>${value}</b><button data-a="${a}" data-v="1" data-k="${a}+" aria-label="More: ${esc(label)}"${value >= max ? ' disabled' : ''}>+</button></div></div>`;
/** Slider over a list of values. Sets s[name] to the chosen value. */
export const slider = (name, label, values, value, fmt = v => v) =>
  `<label class="ctl wide"><span>${esc(label)}<output>${esc(fmt(value))}</output></span><input type="range" id="r-${name}" data-range="${name}" data-values="${esc(JSON.stringify(values))}" min="0" max="${values.length - 1}" value="${values.indexOf(value)}"></label>`;

/**
 * lab = {
 *   title, hint,
 *   tasks: [[id, text], ...],
 *   init: () => state,
 *   view: s => html,              // redrawn after every change
 *   controls: s => html,
 *   on: { action(s, value, api) {} },
 *   set(s, name, api) {},         // optional, after seg() or slider() changed s[name]
 *   every: [ms, (s, api) => {}],  // optional clock, stops when out of view
 * }
 * api.say(html, 'good' | 'bad' | ''), api.done(taskId), api.later(ms, fn), api.reset()
 */
export function mountLab(root, lab, chapterId) {
  let s = lab.init(), stop = false, visible = true;
  const timers = new Set();
  const isDone = () => progress.get(chapterId, 'tasks');
  root.innerHTML = `<h2>${esc(lab.title)}</h2>${lab.hint ? `<p>${lab.hint}</p>` : ''}
    <div class="view"></div><p class="say" role="status">${lab.start ?? ''}</p><div class="controls"></div>
    <ul class="tasks" aria-label="Try this">${lab.tasks.map(([id, t]) => `<li data-t="${id}">${t}</li>`).join('')}</ul>`;
  const [view, say, controls] = ['.view', '.say', '.controls'].map(q => root.querySelector(q));
  let lastControls = '';

  function draw() {
    const scroll = [...view.querySelectorAll('.cells')].map(c => c.scrollLeft);
    view.innerHTML = lab.view(s);
    view.querySelectorAll('.cells').forEach((c, i) => {
      // Follow a new record. Otherwise stay put, but keep the first marker in view.
      const mark = c.querySelector('.new') ? null : c.querySelector('em')?.parentElement;
      if (!mark) { c.scrollLeft = c.scrollWidth; return; }
      c.scrollLeft = scroll[i] ?? 0;
      const left = mark.offsetLeft, right = left + mark.offsetWidth;
      if (left < c.scrollLeft || right > c.scrollLeft + c.clientWidth) c.scrollLeft = left - 60;
    });
    const html = lab.controls(s);
    if (html !== lastControls && !controls.querySelector('input[type=range]:active')) {
      const key = document.activeElement?.dataset?.k ?? document.activeElement?.id;
      controls.innerHTML = lastControls = html;
      if (key && !controls.contains(document.activeElement))
        [...controls.querySelectorAll('[data-k],[id]')].find(e => (e.dataset.k ?? e.id) === key)?.focus({ preventScroll: true });
    }
    const done = isDone();
    root.querySelectorAll('[data-t]').forEach(li => li.classList.toggle('done', !!done[li.dataset.t]));
  }
  const api = {
    say(html, mood = '') { say.innerHTML = html; say.className = `say ${mood}`; },
    done(id) { if (!isDone()[id]) progress.set(chapterId, 'tasks', id, true); },
    later(ms, fn) { const t = setTimeout(() => { timers.delete(t); if (!stop) { fn(s, api); draw(); } }, ms); timers.add(t); return t; },
    reset() { timers.forEach(clearTimeout); timers.clear(); s = lab.init(); api.say(lab.start ?? ''); draw(); },
    draw,
  };
  root.addEventListener('click', e => {
    const b = e.target.closest('[data-a],[data-set]');
    if (!b || b.disabled) return;
    if (b.dataset.set) change(b.dataset.set, b.dataset.v);
    else if (b.dataset.a === 'reset' && !lab.on.reset) return api.reset();
    else lab.on[b.dataset.a](s, b.dataset.v, api);
    draw();
  });
  root.addEventListener('input', e => {
    const { range, values, field } = e.target.dataset;
    if (field) { s[field] = e.target.value; lab.set?.(s, field, api); return; }
    if (!range) return;
    change(range, JSON.parse(values)[e.target.value]);
    draw();
    const fresh = document.createElement('div');
    fresh.innerHTML = lab.controls(s);
    const out = fresh.querySelector(`#${e.target.id}`)?.closest('label').querySelector('output').textContent;
    e.target.closest('label').querySelector('output').textContent = out;
  });
  function change(name, v) {
    // Segments hand over text. Keep numbers and booleans as they were.
    if (typeof s[name] === 'number') v = Number(v);
    if (typeof s[name] === 'boolean') v = String(v) === 'true';
    s[name] = v;
    lab.set?.(s, name, api);
  }
  draw();
  let clock, watcher;
  if (lab.every) {
    watcher = new IntersectionObserver(([x]) => { visible = x.isIntersecting; });
    watcher.observe(root);
    clock = setInterval(() => { if (visible && !document.hidden) { lab.every[1](s, api); draw(); } }, lab.every[0]);
  }
  return () => { stop = true; clearInterval(clock); watcher?.disconnect(); timers.forEach(clearTimeout); };
}

/* ---- Code ---- */
const WORDS = /(\/\/[^\n]*|#[^\n]*|\/\*[\s\S]*?\*\/)|("(?:[^"\\]|\\.)*")|\b(var|new|return|try|catch|for|while|if|else|throw|throws|static|public|private|final|class|void|int|long|boolean|true|false|null|this|continue|implements|extends|import)\b|\b(\d[\d_]*[LlFf]?)\b|\b([A-Z][A-Za-z]*[a-z][A-Za-z]*)\b/g;
export function highlight(code) {
  let out = '', at = 0;
  for (const m of code.matchAll(WORDS)) {
    if (m[1]?.startsWith('#') && m.index && code[m.index - 1] !== '\n') continue;
    const kind = m[1] ? 'c' : m[2] ? 's' : m[3] ? 'k' : m[4] ? 'n' : 't';
    out += `${esc(code.slice(at, m.index))}<span class="t-${kind}">${esc(m[0])}</span>`;
    at = m.index + m[0].length;
  }
  return out + esc(code.slice(at));
}
export const codeBlock = (title, code) =>
  `<div class="code"><header><span>${esc(title)}</span><button data-copy>Copy</button></header><pre tabindex="0"><code>${highlight(code)}</code></pre></div>`;
export const javaBlock = ({ snippet }) => codeBlock(snippets[snippet].file, snippets[snippet].code);

globalThis.addEventListener?.('click', async e => {
  const b = e.target.closest('[data-copy]');
  if (!b) return;
  try { await navigator.clipboard.writeText(b.closest('.code').querySelector('pre').textContent); b.textContent = 'Copied'; }
  catch { b.textContent = 'Select the text to copy'; }
  setTimeout(() => { b.textContent = 'Copy'; }, 1600);
});

/* ---- Quiz ---- */
export function mountQuiz(root, chapter) {
  root.innerHTML = chapter.quiz.map((q, i) => `<fieldset data-q="${i}"><legend>${q.q}</legend><div class="opts">${q.options.map((o, j) =>
    `<button data-o="${j}">${o}</button>`).join('')}</div><p class="why" role="status" hidden></p></fieldset>`).join('');
  root.addEventListener('click', e => {
    const b = e.target.closest('[data-o]');
    if (!b) return;
    const set = b.closest('fieldset'), i = +set.dataset.q, q = chapter.quiz[i], ok = +b.dataset.o === q.answer;
    set.querySelectorAll('[data-o]').forEach(x => x.classList.remove('right', 'wrong'));
    b.classList.add(ok ? 'right' : 'wrong');
    const why = set.querySelector('.why');
    why.hidden = false;
    why.innerHTML = ok ? `<b>Right.</b> ${q.why}` : `<b>Not quite.</b> ${q.hint ?? 'Try another one.'}`;
    if (ok) progress.set(chapter.id, 'quiz', i, true);
  });
}
