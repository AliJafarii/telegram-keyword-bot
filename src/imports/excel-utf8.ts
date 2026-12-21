// ExcelJS 4.4 decodes XML chunks independently, corrupting split UTF-8 characters.
// Install before importing ExcelJS. Keep this compatibility fix in source control.
import { StringDecoder } from 'string_decoder';
const target = require.resolve('exceljs/lib/utils/parse-sax');
const { SaxesParser } = require('saxes');
require(target);
require.cache[target]!.exports = async function* (iterable: AsyncIterable<Buffer | string>) {
  const parser = new SaxesParser();
  const decoder = new StringDecoder('utf8');
  let events: any[] = [];
  let error: Error | undefined;
  parser.on('error', (err: Error) => { error = err; });
  for (const eventType of ['opentag', 'text', 'closetag']) {
    parser.on(eventType, (value: any) => events.push({ eventType, value }));
  }
  for await (const chunk of iterable) {
    parser.write(typeof chunk === 'string' ? chunk : decoder.write(Buffer.from(chunk)));
    if (error) throw error;
    yield events;
    events = [];
  }
  parser.write(decoder.end()).close();
  if (error) throw error;
  if (events.length) yield events;
};
