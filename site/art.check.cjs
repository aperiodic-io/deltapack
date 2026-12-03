// Acceptance check for the site's op art: `node site/art.check.cjs`. Needs Playwright with
// Chromium. The hero tunnel fills the hero edge to edge, moves (still under reduced motion) and
// leaves the headline in the first screen; the agamograph in Numbers reads as written (ink) from
// the left and on disk (paper) from the right; the interference in How it works follows the
// cursor and holds still without it under reduced motion.
const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const url = 'file://' + require('node:path').join(__dirname, 'index.html');

async function page(browser, viewport, reducedMotion) {
  const p = await browser.newPage({ viewport, reducedMotion });
  const errors = [];
  p.on('pageerror', e => errors.push(e.message));
  await p.goto(url);
  await p.waitForTimeout(400);
  return { p, errors };
}

const frame = (p, sel = '.hero canvas') => p.locator(sel).screenshot();
// Mean brightness of a canvas, 0 (ink) to 1 (paper).
const light = (p, sel) => p.locator(sel).evaluate(c => {
  const d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data;
  let sum = 0; for (let i = 0; i < d.length; i += 4) sum += d[i];
  return sum / (d.length / 4) / 255;
});
async function pointAt(p, sel, fx) {
  const b = await p.locator(sel).boundingBox();
  await p.mouse.move(b.x + b.width * fx, b.y + b.height / 2);
  await p.waitForTimeout(150);
}

(async () => {
  const browser = await chromium.launch();
  for (const viewport of [{ width: 1280, height: 800 }, { width: 390, height: 844 }]) {
    const { p, errors } = await page(browser, viewport, 'no-preference');
    const canvas = p.locator('.hero canvas');
    assert.equal(await canvas.getAttribute('aria-hidden'), 'true', 'the tunnel is decoration');
    const box = await canvas.boundingBox();
    assert.equal(Math.round(box.x), 0, 'tunnel starts at the left edge');
    assert.equal(Math.round(box.width), viewport.width, 'tunnel runs edge to edge');
    const painted = await canvas.evaluate(c => {
      const g = c.getContext('2d'), w = c.width - 1, h = c.height - 1;
      return [[0, 0], [w, 0], [0, h], [w, h]].every(([x, y]) => g.getImageData(x, y, 1, 1).data[3] === 255);
    });
    assert.ok(painted, 'the outermost triangle covers every corner');
    for (const sel of ['.hero canvas', '#numbers canvas', '#how canvas'])
      assert.ok(Number(await p.locator(sel).evaluate(c => getComputedStyle(c).opacity)) <= 0.5, sel + ' is translucent');
    assert.equal(await p.locator('.hero').evaluate(h => getComputedStyle(h).backgroundColor), 'rgb(255, 255, 255)', 'the faded tunnel sits on paper, keeping its colours');
    const h1 = await p.locator('.hero h1').boundingBox();
    assert.ok(h1.y + h1.height <= viewport.height, 'headline sits in the first screen');
    const a = await frame(p); await p.waitForTimeout(500); const b = await frame(p);
    assert.ok(!a.equals(b), 'the tunnel moves');
    assert.equal(await p.evaluate(() => document.documentElement.scrollWidth), viewport.width, 'no sideways scroll');
    for (const sel of ['#numbers canvas', '#how canvas'])
      assert.equal(await p.locator(sel).getAttribute('aria-hidden'), 'true', sel + ' is decoration');
    await p.locator('#numbers canvas').scrollIntoViewIfNeeded();
    await pointAt(p, '#numbers canvas', 0.02);
    assert.ok(await light(p, '#numbers canvas') < 0.5, 'agamograph shows the spans as written from the left');
    await pointAt(p, '#numbers canvas', 0.98);
    assert.ok(await light(p, '#numbers canvas') > 0.5, 'agamograph shows the bytes on disk from the right');
    await p.locator('#how canvas').scrollIntoViewIfNeeded();
    await pointAt(p, '#how canvas', 0.1); const m1 = await frame(p, '#how canvas');
    await pointAt(p, '#how canvas', 0.9); const m2 = await frame(p, '#how canvas');
    assert.ok(!m1.equals(m2), 'interference follows the cursor');
    assert.deepEqual(errors, []);
    await p.close();
  }
  const { p } = await page(browser, { width: 1280, height: 800 }, 'reduce');
  const a = await frame(p); await p.waitForTimeout(500); const b = await frame(p);
  assert.ok(a.equals(b), 'reduced motion holds the tunnel still');
  await p.locator('#how canvas').scrollIntoViewIfNeeded(); await p.waitForTimeout(100);
  const c = await frame(p, '#how canvas'); await p.waitForTimeout(500); const d = await frame(p, '#how canvas');
  assert.ok(c.equals(d), 'reduced motion holds the interference still');
  await browser.close();
  console.log('art ok');
})().catch(e => { console.error(e.message); process.exit(1); });
