const fs = require('fs');
const file = { linux: 'libarchilles.so', darwin: 'libarchilles.dylib', win32: 'archilles.dll' }[process.platform];
// Remove first: macOS kills processes that load a signed library overwritten in place.
fs.rmSync('archilles.node', { force: true });
fs.copyFileSync(`target/release/${file}`, 'archilles.node');
