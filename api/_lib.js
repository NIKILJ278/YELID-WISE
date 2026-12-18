// Shared helpers for the YieldWise serverless API (files starting with "_" are not endpoints).
// The data is the output of the Spark batch job in bda/output/json, bundled with the
// functions through "includeFiles" in vercel.json.
const fs = require('fs');
const path = require('path');

const JSON_DIR = path.join(process.cwd(), 'bda', 'output', 'json');
const cache = new Map();

function listResults() {
  return fs.readdirSync(JSON_DIR)
    .filter((f) => f.endsWith('.json'))
    .map((f) => f.slice(0, -5))
    .sort();
}

function load(name) {
  if (!/^[a-z0-9_]+$/.test(name)) return null;          // no paths, only result names
  if (cache.has(name)) return cache.get(name);
  const file = path.join(JSON_DIR, name + '.json');
  if (!fs.existsSync(file)) return null;
  const data = JSON.parse(fs.readFileSync(file, 'utf8'));
  cache.set(name, data);
  return data;
}

function send(res, status, body) {
  res.statusCode = status;
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Cache-Control', 'public, max-age=300, s-maxage=3600');
  res.end(JSON.stringify(body, null, 2));
}

function baseUrl(req) {
  const host = req.headers['x-forwarded-host'] || req.headers.host || 'localhost';
  const proto = req.headers['x-forwarded-proto'] || 'https';
  return `${proto}://${host}`;
}

module.exports = { listResults, load, send, baseUrl };
