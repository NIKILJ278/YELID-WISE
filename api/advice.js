// GET /api/advice?district=Mysuru&month=June&area=2
// Server-side crop advisor: ranks the crops Spark found for that district and sowing month
// by profit adjusted for market demand and risk (same rule as the website), then works out
// totals for the field area.
const { load, send } = require('./_lib');

const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August',
                'September', 'October', 'November', 'December'];
const DEMAND = { 'Very High': 1.15, High: 1.05, Medium: 1.0, Low: 0.85 };
const RISK = { Low: 1.0, Medium: 0.85, High: 0.65 };

const norm = (s) => String(s || '').trim().toLowerCase();

module.exports = (req, res) => {
  const db = load('crop_db');
  const q = req.query || {};
  const districts = Object.keys(db);
  const district = districts.find((d) => norm(d) === norm(q.district));
  const monthIn = norm(q.month);
  const month = MONTHS.find((m) => norm(m) === monthIn || norm(m).slice(0, 3) === monthIn ||
                                   String(MONTHS.indexOf(m) + 1) === monthIn);
  const area = q.area === undefined ? 1 : Number(q.area);

  if (!district || !month || !(area > 0 && area <= 100)) {
    return send(res, 400, {
      error: 'Give a district, a sowing month and a field area in hectares (0-100).',
      example: '/api/advice?district=Mysuru&month=June&area=2',
      districts, months: MONTHS,
    });
  }

  const score = (c) => c.profit * (DEMAND[c.demand] || 1) * (RISK[c.risk] || 0.85);
  const crops = [...db[district][month]].sort((a, b) => score(b) - score(a));
  if (!crops.length) return send(res, 404, { error: `No harvest data for ${district} in ${month}` });

  const top = crops[0];
  const cost = top.cost * area;
  const profit = top.profit * area;
  send(res, 200, {
    district, sowing_month: month, field_area_ha: area,
    recommended: {
      crop: top.crop,
      yield_kg_per_ha: top.yield,
      expected_production_quintals: +(top.yield * area / 100).toFixed(1),
      investment_inr: Math.round(cost),
      expected_profit_inr: Math.round(profit),
      roi_pct: +(100 * profit / cost).toFixed(1),
      planting: top.planting, harvesting: top.harvesting, duration_days: top.duration_days,
      water_need: top.water, market_demand: top.demand, risk: top.risk, soil: top.soil,
      based_on: `${top.samples} harvest reports (${top.source} level), Apache Spark`,
    },
    alternatives: crops.slice(1).map((c) => ({
      crop: c.crop, profit_per_ha_inr: c.profit, yield_kg_per_ha: c.yield, demand: c.demand, risk: c.risk,
    })),
  });
};
