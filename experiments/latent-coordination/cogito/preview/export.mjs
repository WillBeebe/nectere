// Copy only the client runtime and the two stateless API modules into a fresh directory.
import { copyFile, mkdir } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';

if (!process.argv[2]) throw Error('Usage: node export.mjs NEW_DIRECTORY');
const out = resolve(process.argv[2]);
await mkdir(out);
const assets = [
  'index.html', 'app.mjs', 'orb.mjs', 'recorder.mjs', 'style.css', 'mark.svg',
  'core/model.mjs', 'core/weights.mjs', 'ear/ear.mjs', 'ear/digits.mjs',
  'assets/0.wav', 'assets/1.wav', 'assets/2.wav', 'assets/example.wav',
  'assets/changes.json', 'assets/digit.wav'
];
async function add(src, dest) {
  const file = join(out, dest, src);
  await mkdir(dirname(file),{recursive:true});
  await copyFile(new URL((src.startsWith('ear/') ? '../' : './') + src,import.meta.url),file);
}
for (const src of assets) await add(src,'public/cogito');
for (const src of ['api.mjs','core/model.mjs','core/weights.mjs']) await add(src,'lib/cogito');
