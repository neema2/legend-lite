// SAVED CUBES, driven the way a person drives them (docs/DATACUBE_SAVE_SHARE_2026_09_28.md,
// milestone 1 step 1), in a real browser with its real IndexedDB:
//
//   1. open a file, shape a cube, save it from the Cubes window;
//   2. RELOAD the page (nothing survives but the browser's database), open the cube: the page
//      asks for the file (no handle: Playwright hands files to an <input>, which keeps none),
//      and the cube comes back with the SAME typed values;
//   3. a cube over a SAMPLE reopens with no question at all (rebuilt from its seed);
//   4. delete, and the list says so.
//
//   bazel run //datacube:verify_cubes

// first: points Playwright at the Chromium Bazel fetched (as a browser_test; a no-op under bazel run)
import '../../tools/browser/pinned-chromium.mjs';
import { mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { extname, join } from 'node:path';
import { chromium } from 'playwright';

import { readView, sameTyped, stamp } from './typed-view.mjs';

// A PROBE FOR AN ELEMENT THAT IS USUALLY ABSENT (a refusal's status line, a close button already gone) waits this long,
// not Playwright's default 30 s: the CI clean sheet's profile of 2026-12-07 found 8 such probes in verify-flow (~245 s
// of its 418 s on CI) and 6 in verify-cubes (~205 s of 293 s) each waiting the full 30 s for nothing. 2 s still sees an
// element that appears a moment late, so no check is weakened.
const PROBE_MS = 2_000;
import { frames, serve, siteRoot, tmpDir } from './harness.mjs';

const ROOT = siteRoot();
const { port, close: closeServer } = await serve(ROOT);
const URL_BASE = `http://127.0.0.1:${port}`;

// the CSVs it picks, in the test's own temp directory (harness.tmpDir)
const dir = await tmpDir('dc-cubes-');
const csv = join(dir, 'trades.csv');
const lossy = join(dir, 'trades-no-notional.csv');
// a LARGE file picked first and a small one straight after (P2-330): the small one must win
const big = join(dir, 'big-trades.csv');
await writeFile(big, 'region,desk,notional,qty\n'
  + Array.from({ length: 400_000 }, (_, i) => `R${i % 97},D${i % 13},${i},${i % 7}`).join('\n') + '\n');
const small = join(dir, 'small-trades.csv');
await writeFile(small, 'region,desk,notional,qty\nEMEA,Rates,1,1\nAMER,FX,2,2\n');
await writeFile(lossy, 'region,desk,qty\n'
  + Array.from({ length: 60 }, (_, i) => `${['EMEA', 'AMER', 'APAC'][i % 3]},${['Rates', 'Credit', 'FX'][i % 5 % 3]},${i}`).join('\n') + '\n');
await writeFile(csv, 'region,desk,notional,qty\n'
  + Array.from({ length: 60 }, (_, i) =>
    `${['EMEA', 'AMER', 'APAC'][i % 3]},${['Rates', 'Credit', 'FX'][i % 5 % 3]},${(i * 12.5).toFixed(2)},${i}`).join('\n') + '\n');

const browser = await chromium.launch();
// the clipboard: Copy Share Link writes the link there, and the check reads it back
const context = await browser.newContext({ viewport: { width: 1400, height: 900 },
  permissions: ['clipboard-read', 'clipboard-write'] });
const page = await context.newPage();
const pageErrors = [];
page.on('pageerror', (e) => pageErrors.push(e.message));

const results = [];
async function check(name, fn) {
  try {
    const detail = await fn();
    results.push({ name, ok: true });
    console.log(`  ok   ${name}${detail ? ` — ${detail}` : ''}`);
  } catch (e) {
    results.push({ name, ok: false });
    console.log(`  BAD  ${name} — ${String(e.message ?? e).split('\n').slice(0, 4).join(' | ')}`);
  }
}

/** The status bar's readout and the view it says (its `data-view`, counting landed views), to wait for it to change. */
const statusNow = () => page.evaluate(() => {
  const e = document.querySelector('.dc-status-timing');
  return e ? `${e.textContent} #${e.dataset.view}` : '';
});
async function landed(before) {
  await page.waitForFunction((was) => {
    const e = document.querySelector('.dc-status-timing');
    const line = e ? `${e.textContent} #${e.dataset.view}` : '';
    return line !== was && /rows|groups/.test(line) && document.querySelectorAll('.dc-row').length > 0;
  }, before, { timeout: 60_000 });
  await frames(page);
}
async function load() {
  await page.goto(`${URL_BASE}/demo/index.html`);
  await page.waitForSelector('.dc-row', { timeout: 90_000 });
}
/**
 * Pick a hamburger entry by its own label, through its submenus: an entry under View or Insert is
 * shown only once its parent is hovered (and a parent's text holds its children's labels too).
 */
async function pickEntry(label) {
  const item = page.locator(`.dc-menu-item:has(> .dc-menu-label:text-is(${JSON.stringify(label)}))`).first();
  if (!(await item.isVisible())) {
    const parents = await item.evaluate((el) => {
      const out = [];
      for (let p = el.parentElement?.closest('.dc-menu-item'); p; p = p.parentElement?.closest('.dc-menu-item')) {
        out.unshift(p.querySelector(':scope > .dc-menu-label')?.textContent ?? '');
      }
      return out;
    });
    for (const parent of parents) {
      await page.locator(`.dc-menu-item:has(> .dc-menu-label:text-is(${JSON.stringify(parent)}))`).first().hover();
    }
  }
  await item.click();
}
async function burger(label) {
  await page.click('.dc-titlebar-menu');
  await pickEntry(label);
}
/** A host window shown (its menu entry toggles it), the other ones closed. */
async function showWin(id, label) {
  for (const other of ['cubeswin', 'querywin', 'sharewin']) {
    if (other !== id && await page.locator(`#${other}`).isVisible()) {
      // the host windows' close, or Open…'s (a window of its own, as the picker is)
      await page.click(`#${other} .hostwin-close, #${other} .dc-picker-close`);
    }
  }
  if (!(await page.locator(`#${id}`).isVisible())) await burger(label);
  await page.locator(`#${id}`).waitFor({ state: 'visible' });
}
/**
 * The source picker (src/ui/source-picker.ts), to open IN PLACE of the page, as a person does:
 * New Page, then "Add a data source".
 */
async function openPicker() {
  for (const other of ['cubeswin', 'querywin', 'sharewin']) {
    if (await page.locator(`#${other}`).isVisible()) await page.click(`#${other} .hostwin-close, #${other} .dc-picker-close`);
  }
  await burger('New Page');
  await page.locator('.dc-blank').waitFor({ state: 'visible' });
  await page.click('.dc-blank .dc-primary');
  await page.locator('.dc-picker').waitFor({ state: 'visible' });
}
/** A file, through the picker's Files section. */
async function pickFile(file) {
  await openPicker();
  await page.locator('.dc-picker-tab[data-section="files"]').click();
  await page.setInputFiles('.dc-picker-file', file);
}
/** A sample at `rows` rows, through the picker's Examples section. */
async function pickSample(id, rows) {
  await openPicker();
  await page.locator('.dc-picker-tab[data-section="examples"]').click();
  await page.locator(`.dc-picker-card[data-example="${id}"]`).click();
  await page.fill('.dc-picker-rows', String(rows));
  await page.click('.dc-picker-choice .dc-primary');
}
const libMessage = () => page.locator('#cubelib .dc-lib-message').textContent();
async function waitMessage(re) {
  await page.waitForFunction((src) => new RegExp(src).test(
    document.querySelector('#cubelib .dc-lib-message')?.textContent ?? ''), re.source, { timeout: 60_000 });
  return libMessage();
}
/** Shape the cube: grouped by region, the largest notional first -- a part that names notional, so a file that loses
 *  the column loses a part of the cube (a grid's aggregates are its Column Properties: summed by default, named by
 *  nothing). Setup only -- what is tested is the save. */
async function shape() {
  const before = await statusNow();
  await page.evaluate(async () => {
    const app = window.__dataCube;
    const refused = await app.edit([{ kind: 'group', rows: ['region'] },
      { kind: 'sorts', sorts: [{ column: 'notional', direction: 'desc' }] }], 'shape');
    if (refused !== null) throw new Error(refused);
  });
  await landed(before);
}
/** The menu's Save As: its own window (src/ui/save-dialog.ts), the name, Save -- closed once it is saved. */
async function saveAs(name) {
  await burger('Save As\u2026');
  await page.locator('.dc-save').waitFor({ timeout: 10_000 });
  await page.fill('.dc-save-input', name);
  await page.locator('.dc-save-foot .dc-primary').click();
  await page.locator('.dc-save').waitFor({ state: 'detached', timeout: 30_000 });
}
async function openSaved(name) {
  await showWin('cubeswin', 'Open\u2026');
  const row = page.locator('#cubelib .dc-lib-row', { hasText: name });
  await row.waitFor({ timeout: 10_000 });
  const before = await statusNow();
  await row.locator('.dc-lib-button', { hasText: 'Open' }).click();
  return before;
}
const typed = () => readView(page);

try {
  // OPEN… ASKED BEFORE THE PAGE CAN OPEN FILES (2026-10-26, found clicking the published site): the menu offers it as soon
  // as it is drawn, and the page's store answers only once the start's grid has landed. In a browser of its own, the
  // store's database held open until the check lets it go: the start's grid lands, Open… is asked, nothing can show
  // yet -- and once the store answers, the window opens. Each step waits on the page, never on a clock.
  await check('Open… asked before the page can open files opens once it can, the ask not dropped', async () => {
    const held = await browser.newContext({ viewport: { width: 1400, height: 900 } });
    try {
      await held.addInitScript(() => {
        let release;
        const gate = new Promise((r) => { release = r; });
        window.__releaseStore = release;
        const open = IDBFactory.prototype.open;
        IDBFactory.prototype.open = function (name, ...rest) {
          const request = open.call(this, name, ...rest);
          if (name !== 'datacube') return request;
          // the page's store (cube-store.ts openCubeDatabase) told it is open only once released
          let handler = null;
          request.addEventListener('success', (e) => { void gate.then(() => handler?.call(request, e)); });
          Object.defineProperty(request, 'onsuccess', { configurable: true, get: () => handler, set: (f) => { handler = f; } });
          return request;
        };
      });
      const p = await held.newPage();
      p.on('pageerror', (e) => pageErrors.push(e.message));
      await p.goto(`${URL_BASE}/demo/index.html`);
      await p.waitForSelector('.dc-row', { timeout: 90_000 });
      await p.click('.dc-titlebar-menu');
      await p.locator('.dc-menu-item:has(> .dc-menu-label:text-is("Open…"))').first().click();
      if (await p.locator('#cubeswin').count() !== 0) throw new Error('the window opened while the store was held: the check holds nothing');
      // what acts on the page meanwhile is greyed, saying why -- never a click that does nothing
      const save = async () => {
        await p.click('.dc-titlebar-menu');
        const item = p.locator('.dc-menu-item:has(> .dc-menu-label:text-is("Save"))').first();
        const said = { off: await item.getAttribute('aria-disabled'), why: await item.getAttribute('title') };
        await p.keyboard.press('Escape');
        return said;
      };
      const meanwhile = await save();
      if (meanwhile.off !== 'true' || meanwhile.why !== 'The page is still starting') throw new Error(`Save while the store was held: ${JSON.stringify(meanwhile)}`);
      await p.evaluate(() => window.__releaseStore());
      await p.locator('#cubeswin').waitFor({ state: 'visible', timeout: 30_000 });
      await p.click('#cubeswin .dc-picker-close');
      const started = await save();
      if (started.off === 'true') throw new Error(`Save once the page started: ${JSON.stringify(started)}`);
      return 'asked while the store was held, Save greyed "The page is still starting"; opened once it answered, Save then offered';
    } finally {
      await held.close();
    }
  });

  await check('a cube over a file is saved, and the list shows it', async () => {
    await load();
    const before = await statusNow();
    await pickFile(csv);
    await landed(before);
    await shape();
    await saveAs('Trades by region');
    // the saved cubes are listed where they are opened from: Open…
    await showWin('cubeswin', 'Open\u2026');
    await page.locator('#cubelib .dc-lib-row').first().waitFor({ timeout: 10_000 });
    const rows = await page.locator('#cubelib .dc-lib-row').allTextContents();
    if (!rows.some((r) => r.includes('Trades by region'))) throw new Error(`list: ${rows.join(' | ')}`);
    return rows.length + ' saved';
  });

  const savedView = await typed();

  await check('after a reload, opening it asks for the file, then shows the same typed values', async () => {
    await load();
    const before = await openSaved('Trades by region');
    await page.waitForSelector('#cubelib .dc-lib-ask:not([hidden])', { timeout: 10_000 });
    const ask = await page.locator('#cubelib .dc-lib-ask').textContent();
    if (!/trades\.csv/.test(ask ?? '')) throw new Error(`the ask does not name the file: ${ask}`);
    await page.setInputFiles('#cubelib .dc-lib-choose', csv);
    await landed(before);
    const message = await waitMessage(/opened/);
    const now = await typed();
    const differs = savedView.map((c, i) => {
      const n = now[i];
      if (!n || n.name !== c.name || n.type !== c.type) return `${c.name}:${c.type} vs ${n?.name}:${n?.type}`;
      const bad = c.values.findIndex((v, r) => !sameTyped(v, n.values[r] ?? null, c.type));
      return bad < 0 && c.values.length === n.values.length ? null : `${c.name} row ${bad}`;
    }).filter(Boolean);
    if (differs.length) throw new Error(`differs: ${differs.join('; ')}`);
    return `${message.trim()} — ${now.length} columns, ${now[0]?.values.length} rows, identical`;
  });

  await check('changed since saved: the title marks it, and saving clears the mark', async () => {
    const title = () => page.title();
    if ((await title()).startsWith('\u2022')) throw new Error(`marked before any change: ${await title()}`);
    const out = await page.evaluate(async () => {
      const app = window.__dataCube;
      const was = app.snapshot.rows.join(',');
      const refused = await app.edit([{ kind: 'group', rows: ['desk'] }], 'group');
      return `${refused ?? 'applied'} (rows ${was} -> ${app.snapshot.rows.join(',')})`;
    });
    // `edit` resolves once the view has LANDED: no need to watch the status line (3 regions
    // regrouped as 3 desks can read exactly as before, and the wait never ended)
    if (!/^applied/.test(out)) throw new Error(`the change did not land: ${out}`);
    await page.waitForFunction(() => document.title.startsWith('\u2022'), undefined, { timeout: 10_000 })
      .catch(async () => { throw new Error(`not marked after a change (${out}): ${await title()}`); });
    // Save, over the copy it was opened from: the window says so, and closes once it is saved
    await burger('Save');
    await page.locator('.dc-save').waitFor({ timeout: 10_000 });
    const where = (await page.locator('.dc-save-where').textContent()) ?? '';
    if (!/Saves over/.test(where)) throw new Error(`the Save window says "${where}"`);
    await page.locator('.dc-save-foot .dc-primary').click();
    await page.locator('.dc-save').waitFor({ state: 'detached', timeout: 30_000 });
    if ((await title()).startsWith('\u2022')) throw new Error(`still marked after saving: ${await title()}`);
    // A PRESENTATION change runs no query (Leg B): it is a change all the same
    const pinned = await page.evaluate(async () => (await window.__dataCube.edit(
      [{ kind: 'configure', patch: { columns: { desk: { pinned: 'left' } } } }], 'pin')) ?? 'applied');
    if (pinned !== 'applied') throw new Error(`the pin did not apply: ${pinned}`);
    await page.waitForFunction(() => document.title.startsWith('\u2022'), undefined, { timeout: 10_000 })
      .catch(async () => { throw new Error(`a pin (no query) did not mark it: ${await title()}`); });
    return 'marked, saved and clear, marked again by a pin that ran no query';
  });

  await check('opened over a file that lost a column, Save says what it would drop', async () => {
    await load();
    const before = await openSaved('Trades by region');
    await page.waitForSelector('#cubelib .dc-lib-ask:not([hidden])', { timeout: 10_000 });
    await page.setInputFiles('#cubelib .dc-lib-choose', lossy);
    await landed(before);
    const message = await waitMessage(/changes since it was saved/);
    if (!/notional/.test(message)) throw new Error(`the changes do not name notional: ${message}`);
    if (!(await page.title()).startsWith('\u2022')) throw new Error('not marked as changed');
    await page.click('#cubeswin .dc-picker-close');
    // Save, over the copy it was opened from: the window says what that drops BEFORE writing
    await burger('Save');
    await page.locator('.dc-save').waitFor({ timeout: 10_000 });
    await page.locator('.dc-save-foot .dc-primary').click();
    await page.locator('.dc-save-warning:not([hidden])').waitFor({ timeout: 5_000 });
    const warning = await page.locator('.dc-save-warning').textContent();
    if (!/cannot show/.test(warning ?? '')) throw new Error(`no warning: ${warning}`);
    if ((await page.locator('.dc-save-foot .dc-primary').textContent()) !== 'Save over it anyway') {
      throw new Error('the window does not ask again before saving over');
    }
    await page.locator('.dc-save-foot button', { hasText: 'Cancel' }).click();
    await page.locator('.dc-save').waitFor({ state: 'detached', timeout: 5_000 });
    return 'warned before saving over it';
  });

  await check('a cube over a SAMPLE reopens with no question', async () => {
    let before = await statusNow();
    // the cube on screen has unsaved changes (the check above cancelled its save): opening a
    // sample over it asks first -- answered yes here, and the question checked
    let asked = '';
    page.once('dialog', (d) => { asked = d.message(); void d.accept(); });
    await pickSample('trades', 500);
    await landed(before);
    if (!/unsaved changes/.test(asked)) throw new Error(`it did not ask before replacing: "${asked}"`);
    await shape();
    await saveAs('Sample trades');
    const want = await typed();
    await load();
    before = await openSaved('Sample trades');
    await landed(before);
    const message = await waitMessage(/opened/);
    if (!(await page.locator('#cubelib .dc-lib-ask').isHidden())) throw new Error('it asked for a file');
    const got = await typed();
    if (stamp(got) !== stamp(want)) throw new Error('the rebuilt sample shows different values');
    return message.trim();
  });

  await check('delete removes it from the list', async () => {
    await showWin('cubeswin', 'Open\u2026');
    const row = page.locator('#cubelib .dc-lib-row', { hasText: 'Sample trades' });
    await row.locator('.dc-lib-button', { hasText: 'Delete' }).click();
    await page.locator('#cubelib .dc-lib-confirm .dc-lib-button', { hasText: 'Delete' }).click();
    await waitMessage(/deleted/);
    // the window says it before it reads its list again (cube-library.ts #confirmDelete): the row goes when the list is
    // read, so wait for that rather than read the rows the moment the message shows (a busy machine read the old list)
    await page.waitForFunction(() => ![...document.querySelectorAll('#cubelib .dc-lib-row')]
      .some((r) => (r.textContent ?? '').includes('Sample trades')), undefined, { timeout: 30_000 })
      .catch(() => { throw new Error('still listed'); });
    const rows = await page.locator('#cubelib .dc-lib-row').allTextContents();
    return `${rows.length} left`;
  });

  // THE SHARE LINK (milestone 1b): the page's settings in the address, never its data.
  /** Copy the page's share link through the menu, and read it off the clipboard. */
  async function copyLink() {
    // Share... shows the link in a window of its own and copies it; the window says what it holds
    await burger('Share\u2026');
    await page.waitForFunction(() => /^Copied/.test(document.querySelector('#sharenote')?.textContent ?? ''), null, { timeout: 10_000 });
    const said = await page.locator('#sharenote').textContent();
    const url = await page.evaluate(() => navigator.clipboard.readText());
    if (url !== await page.locator('#sharelink').inputValue()) throw new Error('the window and the clipboard disagree');
    await page.click('#sharewin .hostwin-close');
    if (!/#p1\./.test(url)) throw new Error(`not a share link: ${url.slice(0, 80)}`);
    return { url, said };
  }
  /** Wait until the library in `tab` says the page opened: its answer has landed. */
  async function openedIn(tab) {
    try {
      await tab.waitForFunction(() => /opened/.test(document.querySelector('#cubelib .dc-lib-message')?.textContent ?? ''),
        undefined, { timeout: 90_000 });
    } catch {
      const said = await tab.evaluate(() => ({ message: document.querySelector('#cubelib .dc-lib-message')?.textContent ?? '(none)',
        status: document.querySelector('.dc-status-timing')?.textContent ?? '', rows: window.__dataCube?.snapshot.rows,
        url: location.href }));
      throw new Error(`it never said opened: ${JSON.stringify(said)}`);
    }
  }
  /** Where two typed views part, said briefly. */
  const differs = (a, b) => {
    const names = (v) => v.map((c) => `${c.name}:${c.type}[${c.values.length}]`).join(',');
    if (names(a) !== names(b)) return `columns ${names(a)} vs ${names(b)}`;
    const i = a.findIndex((c, k) => stamp(c) !== stamp(b[k]));
    return `column ${a[i].name}: ${stamp(a[i].values.slice(0, 5))} vs ${stamp(b[i].values.slice(0, 5))}`;
  };
  /** A fresh tab at `url`, its errors kept. */
  async function openTab(url) {
    const tab = await context.newPage();
    tab.on('pageerror', (e) => pageErrors.push(`(shared tab) ${e.message}`));
    await tab.goto(url);
    return tab;
  }

  await check('a SAMPLE page\'s link opens the same page in a fresh tab, with no question', async () => {
    await load();
    let before = await statusNow();
    page.once('dialog', (d) => { void d.accept(); });
    await pickSample('trades', 500);
    await landed(before);
    await shape();
    const want = await typed();
    const { url, said } = await copyLink();
    if (!/not its data/.test(said)) throw new Error(`it does not say the link holds no data: ${said}`);
    const tab = await openTab(url);
    try {
      await openedIn(tab);
      const got = await readView(tab);
      if (stamp(got) !== stamp(want)) throw new Error(`the shared page shows different values: ${differs(want, got)}`);
      if (/#p1\./.test(tab.url())) throw new Error('the link stayed in the address: a reload would reopen it over later changes');
      return `${url.length} characters; the same typed values in the fresh tab`;
    } finally {
      await tab.close();
    }
  });

  await check('a page with a chart, shared, opens in a fresh tab with its chart where it was, and locked', async () => {
    await load();
    const before = await statusNow();
    page.once('dialog', (d) => { void d.accept(); });
    await pickSample('trades', 500);
    await landed(before);
    // Insert > Visualization, from a cell's right-click menu: the page gets a board, the chart beside the grid
    await page.locator('.dc-row').nth(1).locator('.dc-cell').nth(2).click({ button: 'right' });
    await page.locator('.dc-menu-item:has(> .dc-menu-label:text-is("Create"))').first().hover();
    await page.locator('.dc-menu-item:has(> .dc-menu-label:text-is("Create")) .dc-menu-item:has(> .dc-menu-label:text-is("Visualization"))').first().click();
    await page.locator('[data-tile^="chart-"]').first().waitFor({ timeout: 20_000 });
    const layout = await page.evaluate(() => JSON.stringify(window.__dataPage.views().sheets));
    const { url } = await copyLink();
    const tab = await openTab(url);
    try {
      await openedIn(tab);
      await tab.locator('[data-tile^="chart-"]').first().waitFor({ timeout: 20_000 });
      const shared = await tab.evaluate(() => ({
        layout: JSON.stringify(window.__dataPage.views().sheets),
        locked: document.querySelector('.dc-bands')?.classList.contains('dc-bands-view') ?? false,
        editing: window.__dataPage.layoutEditing,
        handles: document.querySelectorAll('.dc-band-divider, .dc-band-edge').length,
      }));
      if (shared.layout !== layout) throw new Error(`a different layout: ${shared.layout} vs ${layout}`);
      if (!shared.locked || shared.editing || shared.handles > 0) throw new Error(`not locked: ${JSON.stringify(shared)}`);
      return 'the same bands; locked, no handles';
    } finally {
      await tab.close();
    }
  });

  await check('a FILE page\'s link asks the opener for the file, then shows the same values', async () => {
    await load();
    const before = await statusNow();
    await pickFile(csv);
    await landed(before);
    await shape();
    const want = await typed();
    const { url, said } = await copyLink();
    if (!/needs trades\.csv/.test(said)) throw new Error(`it does not say the file is needed: ${said}`);
    const tab = await openTab(url);
    try {
      await tab.waitForSelector('#cubelib .dc-lib-ask:not([hidden])', { timeout: 90_000 });
      await tab.setInputFiles('#cubelib .dc-lib-choose', csv);
      await openedIn(tab);
      const got = await readView(tab);
      if (stamp(got) !== stamp(want)) throw new Error(`the shared page shows different values: ${differs(want, got)}`);
      return 'asked for trades.csv, then the same typed values';
    } finally {
      await tab.close();
    }
  });

  await check('a damaged link says so, and opens nothing', async () => {
    const tab = await openTab(`${URL_BASE}/demo/index.html#p1.AAAAthisisnotapage`);
    try {
      await tab.waitForFunction(() => /damaged or incomplete/.test(document.querySelector('#cubelib .dc-lib-message')?.textContent ?? ''),
        undefined, { timeout: 90_000 });
      return 'said: damaged or incomplete';
    } finally {
      await tab.close();
    }
  });

  await check('a second file picked while the first is still reading is not taken: the window says it is busy (P2-330)', async () => {
    // The source picker reads a choice INSIDE its window and takes no other until that one lands,
    // so two opens cannot race (the race P2-330 fixed came through the old file bar).
    await load();
    const answer = (d) => { void d.accept(); };
    page.on('dialog', answer); // "open anyway?" -- yes
    await page.evaluate(() => { window.__cubeBefore = window.__dataCube; });
    try {
      await pickFile(big);
      const said = (await page.locator('.dc-picker-status').textContent()) ?? '';
      if (!/Reading big-trades/.test(said)) throw new Error(`while reading, the window says "${said}"`);
      await page.setInputFiles('.dc-picker-file', small);
      await page.locator('.dc-picker').waitFor({ state: 'detached', timeout: 120_000 });
      // a NEW cube on screen, and then no other for a second (measured in the page, G-11): a second pick that lands
      // late replaces it within that window, which the check below then sees
      await page.waitForFunction(() => window.__dataCube !== window.__cubeBefore
        && document.querySelectorAll('.dc-row').length > 0, null, { timeout: 60_000 });
      await page.waitForFunction(() => {
        const now = performance.now();
        if (window.__cubeSeen !== window.__dataCube) {
          window.__cubeSeen = window.__dataCube;
          window.__cubeSince = now;
          return false;
        }
        return now - window.__cubeSince > 1000;
      }, null, { timeout: 30_000, polling: 100 });
    } finally {
      page.off('dialog', answer);
    }
    const title = await page.evaluate(() => window.__dataCube.configuration.reportTitle ?? '');
    if (!/big-trades/.test(title)) throw new Error(`the cube on screen is "${title}", not the file whose read was under way`);
    return `on screen: ${title}; the second pick was not taken`;
  });

  await check('choosing another plane with a file open asks first; No stays (P2-337)', async () => {
    const here = page.url();
    let asked = '';
    // the question, awaited (G-11): it comes or the wait ends, never a fixed sleep
    const question = page.waitForEvent('dialog', { timeout: 10_000 })
      .then(async (d) => { asked = d.message(); await d.dismiss(); }).catch(() => {});
    // where the planner runs is chosen from the status bar's readout
    await page.click('.dc-status-host-pick');
    await page.locator('.dc-menu .dc-menu-item', { hasText: 'Plan remote' }).first().click();
    await question;
    await frames(page);
    if (!asked) throw new Error('it navigated away without asking: the opened file would be lost');
    if (page.url() !== here) throw new Error(`it left for ${page.url()} after No`);
    return `asked: "${asked.slice(0, 60)}…", stayed`;
  });

  // A PAGE OF ITS OWN (docs/DATACUBE_PAGES_DESIGN_2026_10_09.md §6): several sources on one page, every grid alike --
  // the first one removable -- and the page saved and reopened as one thing.
  /** Create > `what` (Visualization, Copy of This Grid), from a cell's right-click menu in the grid `tile`. */
  const insertIn = async (tile, what) => {
    await page.locator(`[data-tile="${tile}"] .dc-row`).nth(1).locator('.dc-cell').nth(1).click({ button: 'right' });
    await page.locator('.dc-menu-item:has(> .dc-menu-label:text-is("Create"))').first().hover();
    await page.locator(`.dc-menu-item:has(> .dc-menu-label:text-is("Create")) .dc-menu-item:has(> .dc-menu-label:text-is("${what}"))`).first().click();
  };
  const chartOf = (tile) => insertIn(tile, 'Visualization');
  /** Reload, open the saved page `name`, and wait for its grids `grids` to show rows. */
  const reopen = async (name, grids) => {
    await load();
    await openSaved(name);
    await waitMessage(/opened/);
    for (const g of grids) await page.locator(`[data-tile="${g}"] .dc-row`).first().waitFor({ timeout: 60_000 });
    await page.click('#cubeswin .dc-picker-close', { timeout: PROBE_MS }).catch(() => {});
  };
  /** The page is not marked as changed (its tab's title has no dot). */
  const unchanged = async () => {
    if ((await page.title()).startsWith('\u2022')) throw new Error(`marked as changed on opening: ${await page.title()}`);
  };
  /** New ▸ Data Source…, an example at `rows` rows: a grid of its own beside the others. */
  const addSample = async (id, rows) => {
    await burger('Data Source\u2026');
    await page.locator('.dc-picker-tab[data-section="examples"]').click();
    await page.locator(`.dc-picker-card[data-example="${id}"]`).click();
    await page.fill('.dc-picker-rows', String(rows));
    await page.click('.dc-picker-choice .dc-primary');
    await page.locator('.dc-picker').waitFor({ state: 'detached', timeout: 60_000 });
  };
  /** The page's views and layout, as JSON with every object's keys in order (a saved page's are written sorted). */
  const views = () => page.evaluate(() => {
    const sorted = (v) => (Array.isArray(v) ? v.map(sorted)
      : v && typeof v === 'object' ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sorted(v[k])])) : v);
    return JSON.stringify(sorted(window.__dataPage.views()));
  });
  let saved = '';

  await check('New ▸ Data Source… on a blank page: its only grid, not capped; the next, beside it, capped', async () => {
    await load();
    page.once('dialog', (d) => { void d.accept(); });
    await burger('New Page');
    await page.locator('.dc-blank').waitFor({ state: 'visible' });
    // the picker's "add", the page empty: the grid it makes is the page's only one (cube-document.ts gridCapped)
    await addSample('trades', 200);
    await page.locator('[data-tile="grid-1"] .dc-row').first().waitFor({ timeout: 60_000 });
    await addSample('dates', 80);
    await page.locator('[data-tile="grid-2"] .dc-row').first().waitFor({ timeout: 60_000 });
    const doc = await page.evaluate(() => window.__dataPage.document('Caps'));
    // a capped grid's configuration holds the row limit (rebuilt); an uncapped one, none
    const caps = doc.cubes.map((c) => `${c.id}: ${c.cube.configuration.maxRows ?? 'none'}`).join(', ');
    if (caps !== 'grid-1: none, grid-2: 1000') throw new Error(`the grids' row limits: ${caps}`);
    return caps;
  });

  await check('a page of two sources, a chart of the second, its FIRST grid removed: saved as one page', async () => {
    await load();
    const before = await statusNow();
    page.once('dialog', (d) => { void d.accept(); });
    await pickSample('trades', 300);
    await landed(before);
    // alone on the page: no header -- its state in its sheet's tab (the user, 2026-10-25)
    if (!(await page.locator('.dc-sheet-state .dc-tile-state').count())) throw new Error('the lone grid\'s state is not in its sheet\'s tab');
    await addSample('dates', 120);
    await page.locator('[data-tile="grid-2"] .dc-row').first().waitFor({ timeout: 60_000 });
    if (await page.locator('.dc-sheet-state .dc-tile-state').count()) throw new Error('two grids, and a lone grid\'s state still in the tab');
    await chartOf('grid-2');
    await page.locator('[data-tile^="chart-"]').first().waitFor({ timeout: 20_000 });
    // the first grid, removed as any other: its tile's x
    await page.locator('[data-tile="grid-1"] .dc-tile-remove').click();
    await page.locator('[data-tile="grid-1"]').waitFor({ state: 'detached', timeout: 10_000 });
    await saveAs('Two sources');
    saved = await views();
    const doc = await page.evaluate(() => window.__dataPage.document('Two sources'));
    const sources = doc.cubes.map((c) => c.cube.source.name);
    if (sources.length !== 1 || !/dates/.test(sources[0])) throw new Error(`saved cubes: ${sources.join(', ')}`);
    return `saved: ${doc.views.map((v) => `${v.id} (${v.kind})`).join(', ')}`;
  });

  await check('after a reload it reopens as it was saved: its grid over its own source, the chart, the layout', async () => {
    await load();
    await openSaved('Two sources');
    await waitMessage(/opened/);
    await page.locator('[data-tile="grid-2"] .dc-row').first().waitFor({ timeout: 60_000 });
    await page.locator('[data-tile^="chart-"]').first().waitFor({ timeout: 20_000 });
    const now = await views();
    if (now !== saved) throw new Error(`reopened as ${now}, saved as ${saved}`);
    await page.click('#cubeswin .dc-picker-close', { timeout: PROBE_MS }).catch(() => {});
    if ((await page.title()).startsWith('\u2022')) throw new Error(`marked as changed on opening: ${await page.title()}`);
    return 'the same views and layout; not marked as changed';
  });

  await check('a page of two grids reopens both, each over its own source', async () => {
    const before = await statusNow();
    page.once('dialog', (d) => { void d.accept(); });
    await pickSample('trades', 200);
    await landed(before);
    await addSample('dates', 80);
    await page.locator('[data-tile="grid-2"] .dc-row').first().waitFor({ timeout: 60_000 });
    await saveAs('Both sources');
    const want = await views();
    await load();
    await openSaved('Both sources');
    await waitMessage(/opened/);
    await page.locator('[data-tile="grid-1"] .dc-row').first().waitFor({ timeout: 60_000 });
    await page.locator('[data-tile="grid-2"] .dc-row').first().waitFor({ timeout: 60_000 });
    const got = await views();
    if (got !== want) throw new Error(`reopened as ${got}, saved as ${want}`);
    // each grid's source in its status bar (its header shows its state and title)
    const heads = await page.locator('.dc-band-tile .dc-status-source').allTextContents();
    if (!(heads.some((h) => /trades/.test(h)) && heads.some((h) => /dates/.test(h)))) throw new Error(`status bars: ${heads.join(' | ')}`);
    await page.click('#cubeswin .dc-picker-close', { timeout: PROBE_MS }).catch(() => {});
    await unchanged();
    return `${heads.join(' and ')}; not marked as changed`;
  });

  await check('Copy of This Grid, then Save: the copy is saved with the page and reopens over the same source', async () => {
    await insertIn('grid-1', 'Copy of This Grid');
    await page.locator('[data-tile="grid-3"] .dc-row').first().waitFor({ timeout: 60_000 });
    await saveAs('With a copy');
    const doc = await page.evaluate(() => window.__dataPage.document('With a copy'));
    const ids = doc.cubes.map((c) => `${c.id}: ${c.cube.source.name}`);
    // the copy beside its grid, over the same source
    if (ids.length !== 3 || !ids.some((i) => /^grid-3: sample-trades/.test(i))) throw new Error(`saved cubes: ${ids.join(', ')}`);
    const want = await views();
    await reopen('With a copy', ['grid-1', 'grid-2', 'grid-3']);
    const got = await views();
    if (got !== want) throw new Error(`reopened as ${got}, saved as ${want}`);
    await unchanged();
    return `saved ${ids.join(', ')}; reopened the same, not marked as changed`;
  });

  await check('a frozen chart of a removed grid: its grid saved off the board, and the chart reopens detached', async () => {
    await chartOf('grid-2');
    const chart = page.locator('[data-tile^="chart-"]').first();
    await chart.waitFor({ timeout: 20_000 });
    const id = await chart.getAttribute('data-tile');
    // pinned through its pill's menu (Dynamic / Pinned / Frozen): a chart that keeps its grouping outlives its grid
    await chart.locator('.dc-tile-state').click();
    await page.locator('.dc-menu .dc-menu-item', { has: page.locator(':scope > .dc-menu-label', { hasText: /^Pinned$/ }) }).first().click();
    await page.locator('[data-tile="grid-2"] .dc-tile-remove').click();
    await page.locator('[data-tile="grid-2"]').waitFor({ state: 'detached', timeout: 10_000 });
    const pill = () => page.locator(`[data-tile="${id}"] .dc-tile-state`).textContent();
    if ((await pill()) !== 'Detached') throw new Error(`the chart says ${await pill()}`);
    await saveAs('Kept grid');
    const doc = await page.evaluate(() => window.__dataPage.document('Kept grid'));
    if (!doc.cubes.some((c) => c.id === 'grid-2') || doc.views.some((v) => v.id === 'grid-2')) {
      throw new Error(`saved cubes ${doc.cubes.map((c) => c.id).join(', ')}, views ${doc.views.map((v) => v.id).join(', ')}`);
    }
    const want = await views();
    await reopen('Kept grid', ['grid-1', 'grid-3']);
    await page.locator(`[data-tile="${id}"]`).waitFor({ timeout: 20_000 });
    if ((await pill()) !== 'Detached') throw new Error(`reopened, the chart says ${await pill()}`);
    const got = await views();
    if (got !== want) throw new Error(`reopened as ${got}, saved as ${want}`);
    await unchanged();
    return `${id} detached, its grid saved off the board; reopened the same, not marked as changed`;
  });

  // SHEETS (the design's §7): a grid on one sheet and the chart that follows it on another, saved, shared and reopened
  await check('a page of two sheets, its chart following a grid on the other sheet: saved, shared and reopened as it was', async () => {
    await load();
    const before = await statusNow();
    page.once('dialog', (d) => { void d.accept(); });
    await pickSample('trades', 300);
    await landed(before);
    await chartOf('grid-1');
    const chart = page.locator('[data-tile^="chart-"]').first();
    await chart.waitFor({ timeout: 20_000 });
    const chartId = await chart.getAttribute('data-tile');
    // the grid onto a new sheet, from its right-click's View ▸ Move to Sheet: its chart stays on the first
    await page.locator('[data-tile="grid-1"] .dc-row .dc-cell').first().click({ button: 'right' });
    await page.locator('.dc-menu-item:has(> .dc-menu-label:text-is("View"))').first().hover();
    const moveTo = '.dc-menu-item:has(> .dc-menu-label:text-is("Move to Sheet"))';
    await page.locator(moveTo).first().hover();
    await page.locator(`${moveTo} .dc-menu-item:has(> .dc-menu-label:text-is("New Sheet"))`).first().click();
    await frames(page);
    const sheets = await page.evaluate(() => window.__dataPage.sheets);
    if (sheets.length !== 2) throw new Error(`${sheets.length} sheets after Move to Sheet > New Sheet`);
    // the second sheet named by a double click on its tab
    const second = page.locator(`.dc-sheet-tab[data-sheet="${sheets[1]}"]`);
    await second.dblclick();
    await second.locator('input').fill('Data');
    await second.locator('input').press('Enter');
    const tabs = await page.locator('.dc-sheet-tab .dc-sheet-label').allTextContents();
    if (JSON.stringify(tabs) !== JSON.stringify(['Sheet 1', 'Data'])) throw new Error(`the tabs say ${tabs.join(', ')}`);
    // the chart follows its grid on the other sheet: the grid regrouped there, the chart regrouped with it
    const specOf = () => page.evaluate((id) => JSON.stringify(window.__dataPage.views().views.find((v) => v.id === id)?.spec), chartId);
    const was = await specOf();
    await second.click();
    // grouped by region, from a region cell's right-click menu: Pivot > Vertical Pivot on region
    await page.locator('[data-tile="grid-1"] .dc-cell[data-column="region"]').first().click({ button: 'right' });
    const pivot = '.dc-menu-item:has(> .dc-menu-label:text-is("Pivot"))';
    await page.locator(pivot).first().hover();
    await page.locator(`${pivot} .dc-menu-item:has(> .dc-menu-label:text-is("Vertical Pivot on region"))`).first().click();
    await page.waitForFunction(([id, w]) => JSON.stringify(window.__dataPage.views().views.find((v) => v.id === id)?.spec) !== w,
      [chartId, was], { timeout: 30_000 });
    await saveAs('Two sheets');
    const want = await views();
    const { url } = await copyLink();
    const tab = await openTab(url);
    try {
      await openedIn(tab);
      await tab.locator(`[data-tile="${chartId}"]`).waitFor({ timeout: 30_000 });
      const shared = await tab.evaluate(() => window.__dataPage.views().sheets.map((s) => s.name ?? s.id).join(', '));
      const here = await page.evaluate(() => window.__dataPage.views().sheets.map((s) => s.name ?? s.id).join(', '));
      if (shared !== here) throw new Error(`the shared page's sheets are ${shared}, not ${here}`);
    } finally {
      await tab.close();
    }
    await load();
    await openSaved('Two sheets');
    await waitMessage(/opened/);
    // it reopens on its first sheet, the chart's; the grid is on the other, running for it
    await page.locator(`[data-tile="${chartId}"]`).waitFor({ timeout: 60_000 });
    await page.locator('[data-tile="grid-1"] .dc-row').first().waitFor({ state: 'attached', timeout: 60_000 });
    await page.click('#cubeswin .dc-picker-close', { timeout: PROBE_MS }).catch(() => {});
    if (await page.evaluate(() => window.__dataPage.shownSheet) !== sheets[0]) throw new Error('it did not reopen on its first sheet');
    const got = await views();
    if (got !== want) throw new Error(`reopened as ${got}, saved as ${want}`);
    await unchanged();
    return `${chartId} on Sheet 1 following grid-1 on Data: saved, shared and reopened the same, not marked as changed`;
  });

  // STACKS (the design's §7.4): two charts in one place, saved and reopened as a stack on its first tab
  await check('a chart dropped on another\'s middle stacks with it; saved and reopened as a stack, on its first tab', async () => {
    await load();
    const before = await statusNow();
    page.once('dialog', (d) => { void d.accept(); });
    await pickSample('trades', 200);
    await landed(before);
    await chartOf('grid-1');
    await chartOf('grid-1');
    await page.locator('[data-tile^="chart-"]').nth(1).waitFor({ timeout: 20_000 });
    const [one, two] = await page.locator('[data-tile^="chart-"]').evaluateAll((els) => els.map((e) => e.dataset.tile));
    const title = await page.locator(`[data-tile="${two}"] .dc-tile-title`).boundingBox();
    const target = await page.locator(`[data-tile="${one}"]`).boundingBox();
    await page.mouse.move(title.x + 20, title.y + title.height / 2);
    await page.mouse.down();
    await page.mouse.move(target.x + target.width / 2, target.y + target.height / 2, { steps: 12 });
    await frames(page);
    await page.mouse.up();
    await frames(page);
    const stack = () => page.evaluate(() => JSON.stringify(window.__dataPage.views().sheets[0].layout).match(/"stack":\[[^\]]*\]/)?.[0]);
    const saved = await stack();
    if (saved !== `"stack":["${one}","${two}"]`) throw new Error(`the page's stack: ${saved}`);
    await saveAs('A stack');
    const want = await views();
    await load();
    await openSaved('A stack');
    await waitMessage(/opened/);
    await page.locator('[data-tile="grid-1"] .dc-row').first().waitFor({ timeout: 60_000 });
    await page.click('#cubeswin .dc-picker-close', { timeout: PROBE_MS }).catch(() => {});
    const got = await views();
    if (got !== want) throw new Error(`reopened as ${got}, saved as ${want}`);
    // on its first tab: the chart that was there first, in front
    const front = await page.locator('.dc-tile-tab.dc-tile-tab-front').first().getAttribute('data-tab');
    if (front !== one) throw new Error(`it reopened on ${front}, not its first tab ${one}`);
    await unchanged();
    return `${two} stacked on ${one}; saved and reopened as the stack, on ${one}`;
  });

  await check('a page file saved before a grid\'s aggregates were its columns\' (cube version 1) is refused, said, the grid as it was', async () => {
    // no older page is read (the user, 2026-10-17: docs/DATACUBE_ONE_GRID_EDIT_PATH_2026_10_17.md): Open… says why
    // one answer to any question ("open over unsaved changes?" -- yes): earlier checks' one-shot answers that never fired
    // are taken off first, so no question is answered twice
    page.removeAllListeners('dialog');
    const answer = (d) => { void d.accept(); };
    page.on('dialog', answer);
    try {
      await load();
      const before = await statusNow();
      await pickSample('trades', 500);
      await landed(before);
      await shape();
      const want = await typed();
      // Export Page File…, as a person keeps one -- then marked as written before: its cube version 1
      const [download] = await Promise.all([page.waitForEvent('download'), burger('Export Page File…')]);
      const doc = JSON.parse(await readFile(await download.path(), 'utf8'));
      doc.cubes[0].cube.version = 1;
      const legacy = join(dir, 'legacy-version.page.json');
      await writeFile(legacy, JSON.stringify(doc));
      await showWin('cubeswin', 'Open\u2026');
      await page.setInputFiles('#cubelib .dc-lib-import', legacy);
      const message = await waitMessage(/no longer read/);
      const got = await typed();
      if (stamp(got) !== stamp(want)) throw new Error(`the grid shown changed: ${differs(want, got)}`);
      return message.replace(/\s+/g, ' ').slice(0, 160);
    } finally {
      page.off('dialog', answer);
    }
  });

  await check('no page errors', async () => {
    if (pageErrors.length) throw new Error(pageErrors.slice(0, 2).join(' | '));
  });
} finally {
  await browser.close();
  closeServer();
}

const bad = results.filter((r) => !r.ok).length;
console.log(`\n${results.length - bad}/${results.length} saved-cube checks work`);
process.exit(bad ? 1 : 0);
