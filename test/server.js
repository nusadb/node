'use strict';

// Starts the NusaDB server the test suites run against: a container of NUSADB_TEST_IMAGE when that is
// set (this needs Docker), else a `nusadb-server` binary built in the surrounding source tree.

const path = require('path');
const fs = require('fs');
const os = require('os');
const net = require('net');
const { spawn, execFileSync } = require('child_process');

const { connect } = require('../src/index');
const { createCertificate } = require('./certificate');

const REPO_ROOT = path.resolve(__dirname, '..', '..', '..');

function serverBinary() {
  const bases = [];
  if (process.env.CARGO_TARGET_DIR) bases.push(process.env.CARGO_TARGET_DIR);
  bases.push(path.join(REPO_ROOT, 'target'));
  const name = process.platform === 'win32' ? 'nusadb-server.exe' : 'nusadb-server';
  for (const base of bases) {
    for (const profile of ['debug', 'release']) {
      const p = path.join(base, profile, name);
      if (fs.existsSync(p)) return p;
    }
  }
  return null;
}

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
    srv.on('error', reject);
  });
}

/** Wait until a session opens: Docker accepts TCP on the port before the server listens. */
async function waitReady(port, credentials, deadlineMs = 60000) {
  const start = Date.now();
  for (;;) {
    try {
      const conn = await connect({ port, database: 'nusadb', connectTimeout: 5000, ...credentials });
      await conn.close();
      return;
    } catch (err) {
      if (Date.now() - start > deadlineMs) throw new Error(`server not ready: ${err.message}`);
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
  }
}

function docker(...args) {
  return execFileSync('docker', args, { encoding: 'utf8' }).trim();
}

async function startContainer(image, serverArgs, credentials, mounts) {
  const id = docker('run', '-d', '--rm', '-p', '127.0.0.1::5678', ...mounts, image,
    '--listen', '0.0.0.0:5678', '--data-dir', '/var/lib/nusadb', ...serverArgs);
  const stop = () => docker('rm', '-f', id);
  try {
    const port = Number(docker('port', id, '5678').split('\n')[0].split(':').pop());
    await waitReady(port, credentials);
    return { port, stop };
  } catch (err) {
    stop();
    throw err;
  }
}

async function startBinary(serverArgs, credentials) {
  const bin = serverBinary();
  if (!bin) {
    console.log('SKIP: no server; set NUSADB_TEST_IMAGE or run `cargo build -p nusadb-server`');
    process.exit(0);
  }
  const port = await freePort();
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nusadb-node-'));
  const child = spawn(bin, ['--listen', `127.0.0.1:${port}`, '--data-dir', dir, ...serverArgs], {
    stdio: 'ignore',
    env: { ...process.env, RUST_LOG: 'error' },
  });
  const stop = () => {
    child.kill();
    try {
      fs.rmSync(dir, { recursive: true, force: true });
    } catch (_e) {
      // ignore
    }
  };
  try {
    await waitReady(port, credentials);
  } catch (err) {
    stop();
    throw err;
  }
  return { port, stop };
}

/** Start a server; `user` and `password`, when given, are the account it accepts, and `tls` makes it
 * take TLS connections only, with the client's side of it in the result's `tls`. */
async function startServer({ user, password, tls } = {}) {
  const serverArgs = user ? ['--auth-user', `${user}:${password}`] : [];
  const credentials = user ? { user, password } : { user: 'u' };
  const image = process.env.NUSADB_TEST_IMAGE;
  const start = (mounts = []) => (image
    ? startContainer(image, serverArgs, credentials, mounts)
    : startBinary(serverArgs, credentials));
  if (!tls) return start();

  const certificate = createCertificate();
  try {
    const dir = image ? '/certs' : certificate.dir;
    serverArgs.push('--tls-cert', `${dir}/cert.pem`, '--tls-key', `${dir}/key.pem`);
    credentials.tls = { ca: fs.readFileSync(path.join(certificate.dir, 'cert.pem')), servername: 'localhost' };
    const server = await start(['-v', `${certificate.dir}:/certs:ro`]);
    const stop = () => {
      server.stop();
      certificate.remove();
    };
    return { ...server, stop, tls: credentials.tls };
  } catch (err) {
    certificate.remove();
    throw err;
  }
}

module.exports = { startServer };
