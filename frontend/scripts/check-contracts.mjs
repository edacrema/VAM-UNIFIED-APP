import fs from 'node:fs/promises';
import openapiTS, { astToString } from 'openapi-typescript';

// CLI inserts a generated-file header; compare the generated declarations.
const declarations = (text) => text.slice(text.indexOf('export interface paths')).replaceAll('\r\n', '\n');

const pairs = [
  ['../../contracts/openapi-v1.json', '../src/api/generated.ts', 'npm run contracts:generate:mfi'],
  [
    '../../contracts/market-bulletin-openapi-v1.json',
    '../src/api/marketBulletinGenerated.ts',
    'npm run contracts:generate:mb',
  ],
  [
    '../../contracts/seasonal-outlook-openapi-v1.json',
    '../src/api/seasonalOutlookGenerated.ts',
    'npm run contracts:generate:so',
  ],
];

for (const [schemaPath, targetPath, command] of pairs) {
  const schema = JSON.parse(await fs.readFile(new URL(schemaPath, import.meta.url), 'utf8'));
  const generated = astToString(await openapiTS(schema));
  const current = await fs.readFile(new URL(targetPath, import.meta.url), 'utf8');
  if (declarations(current) !== declarations(generated)) {
    throw new Error(`TypeScript contract drift in ${targetPath}: run ${command}`);
  }
}

console.log('TypeScript consumer matches OpenAPI');
