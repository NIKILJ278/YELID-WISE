// GET /api/results -> names and links of every Spark result set
const { listResults, send, baseUrl } = require('../_lib');

module.exports = (req, res) => {
  const b = baseUrl(req);
  const names = listResults();
  send(res, 200, { count: names.length, results: names.map((n) => ({ name: n, url: `${b}/api/results/${n}` })) });
};
