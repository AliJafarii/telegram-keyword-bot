const assert = require('node:assert/strict');
const test = require('node:test');

const {
  normalizeFa,
  compactFa,
  skeletonFa,
  normalizeLatin,
  compactLatin,
  skeletonLatin,
  transliterateFaToLatin,
  stripIntentAndParse
} = require('../dist/search/persian-text');

test('normalizeFa folds ZWNJ, punctuation, Arabic letters, diacritics, digits and emoji', () => {
  assert.equal(normalizeFa('انیمیشن‌شاهزاده‌روم'), 'انیمیشن شاهزاده روم');
  assert.equal(normalizeFa('شاهزاده_روم'), 'شاهزاده روم');
  assert.equal(normalizeFa('شاهزاده-روم'), 'شاهزاده روم');
  assert.equal(compactFa('شاهزاده‌روم'), compactFa('شاهزاده روم'));
  assert.equal(compactFa('شاهزاده روم'), compactFa('شاهزاده_روم'));

  assert.equal(normalizeFa('فيلم كارتون'), 'فیلم کارتون');
  assert.equal(normalizeFa('شَاهزَادِه'), 'شاهزاده');
  assert.equal(normalizeFa('شـــاهزاده'), 'شاهزاده');
  assert.equal(normalizeFa('۲۰۱۵ و ١٣٩٤'), '2015 و 1394');
  assert.equal(normalizeFa('شاهزاده روم 🎬✨'), 'شاهزاده روم');
});

test('intent stripping only removes edge intent tokens and keeps internal و/از', () => {
  const parsed = stripIntentAndParse('دانلود فیلم شاهزاده و از روم رایگان');
  assert.equal(parsed.core, 'شاهزاده و از روم');
  assert.ok(parsed.intentTokens.includes('دانلود'));
  assert.ok(parsed.intentTokens.includes('فیلم'));
  assert.ok(parsed.intentTokens.includes('رایگان'));
  assert.equal(parsed.year, undefined);
});

test('intent parsing extracts year, season and episode hints', () => {
  const parsed = stripIntentAndParse('سریال شاهزاده روم 2015 فصل ۲ قسمت ۳');
  assert.equal(parsed.core, 'شاهزاده روم');
  assert.equal(parsed.year, 2015);
  assert.equal(parsed.season, 2);
  assert.equal(parsed.episode, 3);
  assert.ok(parsed.intentTokens.includes('سریال'));

  const attached = stripIntentAndParse('فیلم شاهزاده روم فصل3 قسمت4 1394');
  assert.equal(attached.core, 'شاهزاده روم');
  assert.equal(attached.year, 1394);
  assert.equal(attached.season, 3);
  assert.equal(attached.episode, 4);
});

test('Persian skeleton is shared by shaahzade rom spellings', () => {
  const variants = ['شاهزاده روم', 'شاهزادروم', 'شاهزاده رومه'];
  const skeletons = variants.map((value) => skeletonFa(value));
  assert.deepEqual(skeletons, ['شزدرم', 'شزدرم', 'شزدرم']);
  assert.ok(skeletons[0].length >= 5);
  assert.equal(compactFa('شاهزاده روم').length, 10);
});

test('Finglish transliteration yields deterministic likely variants', () => {
  const variants = transliterateFaToLatin('شاهزاده روم');
  assert.ok(variants.length >= 2 && variants.length <= 4);
  assert.ok(variants.includes('shahzade rom'));
  assert.ok(variants.includes('shahzadeh rome'));
  assert.ok(variants.includes('shahzade room'));
  assert.deepEqual(transliterateFaToLatin('شاهزاده روم'), variants);
});

test('Latin skeleton normalizes digraphs, vowels and terminal h after e', () => {
  assert.equal(normalizeLatin('SHahzadeh  RoOm'), 'Sahzadeh rom');
  assert.equal(compactLatin('shahzade rom'), 'Sahzaderom');
  assert.equal(skeletonLatin('shahzade rom'), skeletonLatin('shahzadeh rome'));
  assert.equal(skeletonLatin('shahzade rom'), skeletonLatin('shahzade room'));
  assert.equal(skeletonLatin('shahzade rom'), 'Shzdrm');
  assert.notEqual(skeletonLatin('shahzadef'), skeletonLatin('shahzade'));
  assert.notEqual(skeletonLatin('shahzadek'), skeletonLatin('shahzade'));
});

test('negative pairs do not collapse to the same skeleton', () => {
  const persianPairs = [
    ['در', 'دل'],
    ['گل', 'کل'],
    ['سلام', 'کلام'],
    ['مرد', 'گرد'],
    ['شیر', 'سیر'],
    ['باد', 'تاب']
  ];
  for (const [left, right] of persianPairs) {
    assert.notEqual(skeletonFa(left), skeletonFa(right), `${left} vs ${right}`);
  }
  const latinPairs = [
    ['shahzade rom', 'shahzade ron'],
    ['khane', 'khame'],
    ['salam', 'kalam']
  ];
  for (const [left, right] of latinPairs) {
    assert.notEqual(skeletonLatin(left), skeletonLatin(right), `${left} vs ${right}`);
  }
});
test('transliteration covers final ه, و/ی vowel spellings and short-vowel epenthesis', () => {
  const khane = transliterateFaToLatin('خانه');
  assert.ok(khane.includes('khane'));
  assert.ok(khane.includes('khaneh'));
  const rom = transliterateFaToLatin('روم');
  assert.ok(rom.includes('rom'));
  assert.ok(rom.includes('room'));
  assert.ok(rom.includes('rum'));
  assert.ok(transliterateFaToLatin('سلام').includes('salam'));
  assert.ok(transliterateFaToLatin('شیر').includes('sheer'));
});

test('intent stripping keeps internal year-like numbers and handles ZWNJ subtitle phrase', () => {
  const internal = stripIntentAndParse('شاهزاده 1402 روم');
  assert.equal(internal.core, 'شاهزاده 1402 روم');
  assert.equal(internal.year, 1402);
  assert.deepEqual(internal.intentTokens, []);

  const zwnj = stripIntentAndParse('دانلود فیلم شاهزاده روم زیر‌نویس');
  assert.equal(zwnj.core, 'شاهزاده روم');
  assert.ok(zwnj.intentTokens.includes('دانلود'));
  assert.ok(zwnj.intentTokens.includes('فیلم'));
});
