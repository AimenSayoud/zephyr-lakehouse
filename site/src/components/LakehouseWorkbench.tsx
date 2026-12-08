'use client';

import { useState } from 'react';
import lakehouseData from '../../public/data/lakehouse_gold.json';

interface DailyPoint {
  date: string;
  temp_max_c: number;
  temp_mean_c: number;
  pm2_5_mean_ugm3: number;
  european_aqi_max: number;
  thermal_band: string;
  aqi_band: string;
}

interface CitySummary {
  city_id: string;
  city_name: string;
  country_code: string;
  country_name: string;
  nuts2_code: string;
  temp_max_peak_c: number;
  temp_mean_c: number;
  pm2_5_mean_ugm3: number;
  european_aqi_max: number;
  alert_days: number;
  daily: DailyPoint[];
}

interface LineageNode {
  id: string;
  layer: string;
  engine: string;
  rows: number;
  contract: string;
}

const CITIES = lakehouseData.cities as CitySummary[];
const LINEAGE = lakehouseData.lineage as LineageNode[];
const MAX_ROWS = Math.max(...LINEAGE.map((n) => n.rows), 1);

export function LakehouseWorkbench() {
  const [selectedCityId, setSelectedCityId] = useState<string>(CITIES[0]?.city_id ?? 'amsterdam-nl');
  const [selectedNodeId, setSelectedNodeId] = useState<string>(LINEAGE[0]?.id ?? 'bronze');

  const activeCity = CITIES.find((c) => c.city_id === selectedCityId) ?? CITIES[0];
  const activeNode = LINEAGE.find((n) => n.id === selectedNodeId) ?? LINEAGE[0];

  return (
    <div className="lab-card">
      <div className="wb-toolbar">
        <div className="wb-toolbar-title">
          <strong>Medallion Lakehouse &amp; Gold Mart Explorer</strong>
          <span className="wb-meta-mono">
            Window {lakehouseData.report.window.start_date} → {lakehouseData.report.window.end_date} ·{' '}
            {lakehouseData.report.dbt_quality_contracts.passed}/{lakehouseData.report.dbt_quality_contracts.total_tests}{' '}
            dbt contracts passed
          </span>
        </div>
      </div>

      <div className="wb-split">
        {/* Left: Interactive Medallion Lineage & Data Contracts */}
        <div className="lab-panel">
          <div className="wb-panel-head">
            <strong>Bronze → Silver → Gold Lineage</strong>
            <p>
              Select any medallion table or dbt model to inspect its execution engine, verified row volume, and data contract.
            </p>
          </div>

          <div className="wb-list">
            {LINEAGE.map((node) => {
              const isSelected = node.id === selectedNodeId;
              const pct = node.rows === 0 ? 4 : Math.max(12, Math.round((Math.log10(node.rows + 1) / Math.log10(MAX_ROWS + 1)) * 100));
              return (
                <button
                  key={node.id}
                  type="button"
                  onClick={() => setSelectedNodeId(node.id)}
                  className={`wb-mode-btn ${isSelected ? 'active' : ''}`}
                >
                  <div className="wb-mode-head">
                    <span className="wb-mode-name">
                      {node.layer} · {node.engine}
                    </span>
                    <span className="wb-mode-nums">{node.rows.toLocaleString()} rows</span>
                  </div>
                  <div className="wb-bar-track">
                    <div
                      className={`wb-bar-fill ${node.id === 'quarantine' ? 'baseline' : ''}`}
                      style={{ width: `${pct}%` }}
                    />
                  </div>
                </button>
              );
            })}
          </div>

          {activeNode && (
            <div className="wb-telemetry-foot">
              <span className="wb-query-label">Active Node Contract</span>
              <code className="wb-stac-id">
                {activeNode.layer}: {activeNode.engine} — {activeNode.contract}
              </code>
            </div>
          )}
        </div>

        {/* Right: Real 12-City European Gold Fact Explorer */}
        <div className="lab-panel">
          <div className="wb-panel-head">
            <strong>Gold Star Schema — 12 European NUTS-2 Hubs</strong>
            <p>
              Real July 2025 Open-Meteo ERA5 weather &amp; air-quality aggregates queried from{' '}
              <code>fct_eu_climate_daily</code>.
            </p>
          </div>

          <div className="lab-tabs" role="tablist" aria-label="Select European city">
            {CITIES.map((city) => (
              <button
                key={city.city_id}
                type="button"
                role="tab"
                aria-selected={city.city_id === selectedCityId}
                className={`lab-tab ${city.city_id === selectedCityId ? 'active' : ''}`}
                onClick={() => setSelectedCityId(city.city_id)}
              >
                {city.city_name} ({city.country_code})
              </button>
            ))}
          </div>

          {activeCity && (
            <>
              <div className="lab-kv-grid">
                <div className="lab-kv">
                  <span className="lab-kv-label">NUTS-2 Peak Temp</span>
                  <span className="lab-kv-val">{activeCity.temp_max_peak_c.toFixed(1)} °C</span>
                </div>
                <div className="lab-kv">
                  <span className="lab-kv-label">14d Mean PM2.5</span>
                  <span className="lab-kv-val">{activeCity.pm2_5_mean_ugm3.toFixed(1)} µg/m³</span>
                </div>
                <div className="lab-kv">
                  <span className="lab-kv-label">Alert Days</span>
                  <span className="lab-kv-val">
                    {activeCity.alert_days} / {activeCity.daily.length}
                  </span>
                </div>
              </div>

              <div className="wb-telemetry-foot">
                <span className="wb-query-label">
                  Daily Gold Observations ({activeCity.city_name}, {activeCity.nuts2_code})
                </span>
                <div className="wb-list wb-list-scroll">
                  {activeCity.daily.map((d) => (
                    <div key={d.date} className="wb-scene-row">
                      <span className="wb-scene-date">{d.date}</span>
                      <span className="wb-scene-metric">
                        Max {d.temp_max_c.toFixed(1)}°C · PM2.5 {d.pm2_5_mean_ugm3.toFixed(1)}
                      </span>
                      <span
                        className={`wb-scene-valid ${d.thermal_band !== 'NORMAL' || d.aqi_band !== 'GOOD_AQI' ? 'warn' : ''}`}
                      >
                        {d.thermal_band === 'EXTREME_HEAT'
                          ? 'HEAT 32°+'
                          : d.thermal_band === 'HEAT_ADVISORY'
                            ? 'HEAT 28°+'
                            : d.aqi_band === 'POOR_AQI'
                              ? 'POOR AQI'
                              : 'OK'}
                      </span>
                    </div>
                  ))}
                </div>
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
