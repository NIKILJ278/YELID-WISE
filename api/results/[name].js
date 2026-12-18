// GET /api/results/<name> -> one Spark result set, e.g. /api/results/districts
// Optional ?limit=N for list results.
const { listResults, load, send } = require('../_lib');

module.exports = (req, res) => {
  const name = String((req.query && req.query.name) || '').toLowerCase();
  const data = load(name);
  if (data === null) {
    return send(res, 404, { error: `No result set called "${name}"`, available: listResults() });
  }
  const limit = parseInt((req.query && req.query.limit) || '', 10);
  if (Array.isArray(data) && limit > 0) {
    return send(res, 200, { name, total: data.length, rows: data.slice(0, limit) });
  }
  send(res, 200, data);
};
