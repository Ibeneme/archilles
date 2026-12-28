const fs = require('fs');
const file = { linux: 'liboxiwire.so', darwin: 'liboxiwire.dylib', win32: 'oxiwire.dll' }[process.platform];
// Remove first: macOS kills processes that load a signed library overwritten in place.
fs.rmSync('oxiwire.node', { force: true });
fs.copyFileSync(`target/release/${file}`, 'oxiwire.node');
