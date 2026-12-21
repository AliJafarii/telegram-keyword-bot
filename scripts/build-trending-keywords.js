const path = require('path');
const root = '/root/telegram-keyword-bot';
const ExcelJS = require(path.join(root, 'node_modules/exceljs'));

const titles = [
  // series 1405
  {t: 'بامداد خمار', kind: 'سریال', platform: 'نمایش خانگی', en: ['bamdad khomar', 'bamdadkhoomar', 'bamdad khomar serial']},
  {t: 'یل', kind: 'سریال', platform: 'فیلم نت', en: ['yal', 'yel', 'yal serial']},
  {t: 'کوری', kind: 'سریال', platform: 'فیلم نت', en: ['koori', 'kuri']},
  {t: 'گل سنگ', kind: 'سریال', platform: 'نمایش خانگی', en: ['gol sang', 'golsang']},
  {t: 'بدنام', kind: 'سریال', platform: 'فیلیمو', en: ['badnam', 'bad naam']},
  {t: 'بی عاطفه', kind: 'سریال', platform: 'فیلم نت', en: ['bi atefe', 'biatefe', 'biatofe']},
  {t: 'هزارتو', kind: 'سریال', platform: 'شیدا', en: ['hezarto', 'hazarto']},
  {t: 'منشور', kind: 'سریال', platform: 'فیلم نت', en: ['manshour', 'manshur']},
  {t: 'صددام', kind: 'سریال', platform: 'فیلم نت', en: ['saddam', 'sad dam']},
  {t: '۲۱', kind: 'سریال', platform: 'نمایش خانگی', en: ['21']},
  {t: 'کلاغ', kind: 'سریال', platform: 'نمایش خانگی', en: ['kalagh', 'kalag']},
  {t: 'سووشون', kind: 'سریال', platform: 'نمایش خانگی', en: ['sooshun', 'sushun', 'sooshoon']},
  {t: 'محکوم', kind: 'سریال', platform: 'نمایش خانگی', en: ['mahkoom', 'mahkum']},
  {t: 'شغال', kind: 'سریال', platform: 'نمایش خانگی', en: ['shoghal', 'shogal']},
  {t: 'از یاد رفته', kind: 'سریال', platform: 'نمایش خانگی', en: ['az yad rafte', 'azyadrafte']},
  {t: 'آرزوهای چپکی', kind: 'سریال', platform: 'نمایش خانگی', en: ['arezouhaye chapaki', 'arezoohaye chapaki']},
  {t: 'جزر و مد', kind: 'سریال', platform: 'نمایش خانگی', en: ['jazr o mad', 'jazro mad']},
  {t: 'اجل معلق', kind: 'سریال', platform: 'نمایش خانگی', en: ['ajal moallaq', 'ajal moallagh']},
  // cinema 1405
  {t: 'کفایت مذاکرات', kind: 'فیلم', platform: 'اکران سینما', en: ['kefayat mozakarat', 'kefayat mozakerat']},
  {t: 'تهران کنارت', kind: 'فیلم', platform: 'اکران سینما', en: ['tehran kenarat', 'tehran kenaret']},
  {t: 'استخر', kind: 'فیلم', platform: 'اکران سینما', en: ['estakhr', 'estakhar']},
  {t: 'لباس شخصی', kind: 'فیلم', platform: 'اکران سینما', en: ['lebas shakhsi', 'lebas shakhsi']},
  {t: 'تاکسیدرمی', kind: 'فیلم', platform: 'اکران سینما', en: ['taxidermi', 'taksidermi']},
  {t: 'آنتیک', kind: 'فیلم', platform: 'اکران سینما', en: ['antik', 'antic']},
  {t: 'خواب نما', kind: 'فیلم', platform: 'اکران سینما', en: ['khab nema', 'khabnama']},
  {t: 'نیم شب', kind: 'فیلم', platform: 'اکران سینما', en: ['nim shab', 'nime shab']},
  {t: 'بهشت تبهکاران', kind: 'فیلم', platform: 'اکران سینما', en: ['behesht tabekaran', 'behesht tabekaran']},
  {t: 'خط نجات', kind: 'فیلم', platform: 'اکران سینما', en: ['khat nejat', 'khate nejat']},
  {t: 'احمد', kind: 'فیلم', platform: 'اکران سینما', en: ['ahmad', 'ahmed']},
  {t: 'بت', kind: 'فیلم', platform: 'اکران سینما', en: ['bot', 'but']},
  {t: 'بیدار', kind: 'فیلم', platform: 'اکران سینما', en: ['bidar', 'beedar']},
  {t: 'خواب', kind: 'فیلم', platform: 'اکران سینما', en: ['khab', 'khwab']},
  {t: 'ماجراجویی در جزیره جیمز باند', kind: 'فیلم', platform: 'اکران سینما', en: ['james bond island', 'jazire james bond']}
];

const faVariants = (t) => {
  const out = new Set([t]);
  out.add(t.replace(/\u200c/g, ' '));
  out.add(t.replace(/\u200c/g, ''));
  out.add(t.replace(/\u200c/g, ''));
  out.add(t.replace(/ /g, ''));
  out.add(t.replace(/ي/g, 'ی').replace(/ك/g, 'ک'));
  out.add(t.replace(/ی/g, 'ي').replace(/ک/g, 'ك'));
  return [...out].filter(Boolean);
};

const enVariants = (base) => {
  const out = new Set();
  const push = (s) => { if (s) out.add(s); };
  for (const b of base) {
    push(b);
    push(b.replace(/\s+/g, ''));
    push(b.replace(/\s+/g, '-'));
    push(b.replace(/kh/g, 'x'));
    push(b.replace(/gh/g, 'q'));
    push(b.replace(/oo/g, 'u'));
    push(b.replace(/aa/g, 'a'));
    push(b.replace(/\bu\b/g, 'oo'));
  }
  return [...out];
};

(async () => {
  const wb = new ExcelJS.Workbook();
  const kw = wb.addWorksheet('کلیدواژه ها');
  kw.columns = [
    {header: 'ردیف', key: 'i', width: 7},
    {header: 'عنوان', key: 'title', width: 30},
    {header: 'نوع', key: 'kind', width: 10},
    {header: 'وضعیت', key: 'platform', width: 16},
    {header: 'کلیدواژه', key: 'keyword', width: 36},
    {header: 'زبان', key: 'lang', width: 10},
    {header: 'نوع نگارش', key: 'variant', width: 18}
  ];
  const titlesSheet = wb.addWorksheet('عنوان ها');
  titlesSheet.columns = [
    {header: 'ردیف', key: 'i', width: 7},
    {header: 'عنوان', key: 'title', width: 30},
    {header: 'نوع', key: 'kind', width: 10},
    {header: 'وضعیت', key: 'platform', width: 16},
    {header: 'تعداد حالت نوشتاری', key: 'n', width: 20}
  ];

  let i = 0;
  let ti = 0;
  const all = new Set();
  for (const item of titles) {
    ti += 1;
    const fa = [...faVariants(item.t)];
    if ([...item.t].length <= 4 && !item.t.includes(' ')) fa.push(`${item.kind} ${item.t}`);
    const en = enVariants(item.en);
    const rows = [];
    for (const v of fa) rows.push({v, lang: 'فارسی', variant: v === item.t ? 'اصلی' : (v.includes(' ') ? 'با فاصله' : 'بدون فاصله/نویسه عربی')});
    for (const v of en) rows.push({v, lang: 'فنگلیش', variant: 'آوانگاری'});
    for (const r of rows) {
      if (all.has(r.v)) continue;
      all.add(r.v);
      i += 1;
      kw.addRow({i, title: item.t, kind: item.kind, platform: item.platform, keyword: r.v, lang: r.lang, variant: r.variant});
    }
    titlesSheet.addRow({i: ti, title: item.t, kind: item.kind, platform: item.platform, n: rows.length});
  }
  kw.getRow(1).font = {bold: true};
  kw.views = [{state: 'frozen', ySplit: 1}];
  titlesSheet.getRow(1).font = {bold: true};

  const out = process.argv[2] || '/root/trending-keywords.xlsx';
  await wb.xlsx.writeFile(out);
  console.log('TITLES', titles.length, 'KEYWORDS', i, 'FILE', out);
})();
