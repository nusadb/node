'use strict';

// Makes the certificate of the TLS tests with the `openssl` command, so that no private key is kept in
// the repository.

const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFileSync } = require('child_process');

const CONFIG = `
[req]
prompt = no
distinguished_name = name
x509_extensions = server
[name]
CN = localhost
[server]
subjectAltName = DNS:localhost
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth
`;

/** Write a self-signed certificate for `localhost` to `cert.pem` in a new directory, and its key to
 * `key.pem`. Returns the directory and how to remove it. */
function createCertificate() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nusadb-node-tls-'));
  const remove = () => fs.rmSync(dir, { recursive: true, force: true });
  const file = (name) => path.join(dir, name);
  try {
    fs.writeFileSync(file('openssl.cnf'), CONFIG);
    execFileSync('openssl', [
      'req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-nodes', '-days', '2',
      '-config', file('openssl.cnf'), '-keyout', file('key.pem'), '-out', file('cert.pem'),
    ], { stdio: 'pipe' });
    // The server in the container runs as another user.
    fs.chmodSync(dir, 0o755);
    fs.chmodSync(file('key.pem'), 0o644);
  } catch (err) {
    remove();
    if (err.code === 'ENOENT') throw new Error('the TLS tests need the `openssl` command');
    throw err;
  }
  return { dir, remove };
}

module.exports = { createCertificate };
