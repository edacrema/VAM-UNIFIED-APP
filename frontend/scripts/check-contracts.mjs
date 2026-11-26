import fs from 'node:fs/promises';
import openapiTS, { astToString } from 'openapi-typescript';

const schema = JSON.parse(await fs.readFile(new URL('../../contracts/openapi-v1.json', import.meta.url), 'utf8'));
const generated = astToString(await openapiTS(schema));
const current = await fs.readFile(new URL('../src/api/generated.ts', import.meta.url), 'utf8');
// CLI inserts a generated-file header; compare the generated declarations.
const declarations = (text) => text.slice(text.indexOf('export interface paths')).replaceAll('\r\n', '\n');
if (declarations(current) !== declarations(generated)) {
  throw new Error('TypeScript contract drift: run npm run contracts:generate');
}
console.log('TypeScript consumer matches OpenAPI');
