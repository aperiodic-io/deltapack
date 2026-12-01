// Acceptance check for the site's hero, the infinite-delta tunnel: `node site/hero.check.cjs`.
// Needs Playwright with Chromium. It checks that the tunnel fills the hero edge to edge, moves
// (and holds still under reduced motion), and leaves the headline readable in the first screen.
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

const frame = p => p.locator('.hero canvas').screenshot();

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
    const h1 = await p.locator('.hero h1').boundingBox();
    assert.ok(h1.y + h1.height <= viewport.height, 'headline sits in the first screen');
    const a = await frame(p); await p.waitForTimeout(500); const b = await frame(p);
    assert.ok(!a.equals(b), 'the tunnel moves');
    assert.equal(await p.evaluate(() => document.documentElement.scrollWidth), viewport.width, 'no sideways scroll');
    assert.deepEqual(errors, []);
    await p.close();
  }
  const { p } = await page(browser, { width: 1280, height: 800 }, 'reduce');
  const a = await frame(p); await p.waitForTimeout(500); const b = await frame(p);
  assert.ok(a.equals(b), 'reduced motion holds the tunnel still');
  await browser.close();
  console.log('hero ok');
})().catch(e => { console.error(e.message); process.exit(1); });
