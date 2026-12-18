// GET /api  -> what this backend offers, with ready-to-click links
const { listResults, load, send, baseUrl } = require('./_lib');

module.exports = (req, res) => {
  const b = baseUrl(req);
  const run = load('run') || {};
  send(res, 200, {
    service: 'YieldWise big data API',
    description: 'Serves the results of the Apache Spark batch job (bda/batch_analytics.py) and a server-side crop advisor.',
    data_generated: run.finished || null,
    spark: run.spark_version ? `Spark ${run.spark_version} (${run.master})` : null,
    endpoints: {
      [`${b}/api/stats`]: 'Headline numbers: KPIs, data cleaning, model accuracy, timings',
      [`${b}/api/advice?district=Mysuru&month=June&area=2`]: 'Crop advice for a district, sowing month and field area (hectares)',
      [`${b}/api/advice?district=Vijayapura&month=October`]: 'Another example (area defaults to 1 ha)',
      [`${b}/api/results`]: 'List of every Spark result set',
      [`${b}/api/results/districts`]: 'One result set by name (any name from /api/results)',
    },
    results: listResults().map((n) => `${b}/api/results/${n}`),
    explorer: `${b}/backend`,
  });
};
