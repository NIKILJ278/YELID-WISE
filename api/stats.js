// GET /api/stats -> the headline numbers of the big data run
const { load, send } = require('./_lib');

module.exports = (req, res) => {
  const k = load('kpis') || {};
  const c = load('cleaning') || {};
  const d = load('dataset') || {};
  const ym = load('yield_model') || {};
  const seg = load('segments') || {};
  const up = load('uplift') || [];
  const t = load('timings') || {};
  const run = load('run') || {};
  const lv = load('live') || {};
  const followed = up.find((r) => r.followed === true) || {};
  const other = up.find((r) => r.followed === false) || {};
  send(res, 200, {
    run: { finished: run.finished, spark: run.spark_version, master: run.master, cores: run.cores },
    dataset: {
      raw_rows: d.raw,
      raw_csv_mb: d.raw_csv_mb,
      parquet_mb: d.parquet_mb,
      parquet_partitions: d.parquet_partitions,
      period: d.period,
    },
    cleaning: {
      raw_requests: c.raw_rows, removed: c.total_removed, removed_pct: c.removed_pct, clean_requests: c.clean_rows,
      district_names_fixed: c.district_names_fixed, crop_names_fixed: c.crop_names_fixed,
      injected: c.injected,
    },
    kpis: {
      requests: k.requests, active_farmers: k.active_farmers, farmers: k.farmers, harvests: k.harvests,
      production_tonnes: Math.round(k.production_tonnes), follow_rate: k.follow_rate,
      orders: k.orders, order_value_inr: k.order_value,
    },
    advice_effect: {
      yield_when_followed: followed.yield_ratio, yield_otherwise: other.yield_ratio,
      loss_share_followed: followed.loss_share, loss_share_otherwise: other.loss_share,
    },
    kmeans: { k: seg.best_k, silhouette: seg.silhouette, farmers: seg.farmers_clustered,
              segments: (seg.profiles || []).map((p) => ({ segment: p.segment, farmers: p.farmers })) },
    yield_model: { r2: ym.r2, baseline_r2: ym.baseline_r2_crop_mean, mape: ym.mape, within_20pct: ym.within_20pct },
    streaming_demo: { readings: lv.readings, micro_batches: lv.batches, late_readings: lv.late_readings,
                      alerts: (lv.alerts || []).length },
    batch_seconds: t.total,
  });
};
