const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const { isGenericTitle } = require('../src/catalog/title-specificity');

test('frequency-list common words classify generic titles', () => {
  for (const title of ['انتخاب', 'آنها', 'زندگی', 'دو', 'غیر منتظره', 'عاشقانه']) {
    assert.equal(isGenericTitle(title), true, title);
  }
  assert.equal(isGenericTitle('آن‌ها'), true);
});

test('multiword titles with an uncommon token and single uncommon titles stay non-generic', () => {
  for (const title of ['عین شین قاف', 'مرد عنکبوتی', 'گلادیاتور', 'پرویز خان']) {
    assert.equal(isGenericTitle(title), false, title);
  }
});
