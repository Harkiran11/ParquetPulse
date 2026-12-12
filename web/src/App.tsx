import { useEffect, useMemo, useState } from "react"

type QuantileRow = {
  group_key: string
  event_count: number
  avg_ms?: number
  p50_ms: number
  p95_ms: number
  p99_ms: number
  max_ms: number
}

type Finding = {
  kind: string
  severity: "warning" | "error" | string
  message: string
  subject?: string | null
}

type FileInfo = {
  path: string
  size_mb: number
  rows: number
  row_groups: number
  codecs: string[]
}

type DiffRegression = {
  metric: string
  subject: string
  baseline: number | null
  candidate: number | null
  delta_pct: number | null
  threshold_pct: number
  message: string
}

type Report = {
  label?: string
  dataset?: string
  summary: {
    event_count: number
    run_count: number
    event_name_count: number
    error_count: number
    min_ts: string | null
    max_ts: string | null
  }
  runs?: Array<Record<string, unknown>>
  latency_quantiles: QuantileRow[]
  partition_skew?: Array<Record<string, unknown>>
  findings: Finding[]
  files: {
    file_count: number
    total_rows: number
    total_size_mb: number
    codecs: string[]
    files: FileInfo[]
  }
  diff?: {
    baseline_path: string
    candidate_path: string
    has_regressions: boolean
    regressions: DiffRegression[]
  } | null
}

function formatNumber(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) return "-"
  return new Intl.NumberFormat("en-US").format(value)
}

function formatMs(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) return "-"
  return `${value.toFixed(1)} ms`
}

function formatDelta(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) return "n/a"
  const sign = value > 0 ? "+" : ""
  return `${sign}${value.toFixed(2)}%`
}

function severityClass(severity: string): string {
  if (severity === "error") return "error"
  if (severity === "warning") return "warn"
  return ""
}

function shortPath(path: string): string {
  const parts = path.split("/")
  return parts.length > 3 ? `.../${parts.slice(-3).join("/")}` : path
}

export function App() {
  const [report, setReport] = useState<Report | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    const url = new URL("report.json", window.location.href).toString()
    fetch(url)
      .then(async (res) => {
        if (!res.ok) throw new Error(`Could not load report.json (${res.status})`)
        return (await res.json()) as Report
      })
      .then(setReport)
      .catch((err: unknown) => {
        setError(err instanceof Error ? err.message : "Failed to load report")
      })
  }, [])

  const maxP99 = useMemo(() => {
    if (!report?.latency_quantiles?.length) return 1
    return Math.max(...report.latency_quantiles.map((r) => r.p99_ms || 0), 1)
  }, [report])

  if (error) {
    return (
      <div className="page">
        <div className="card panel">
          <h1>ParquetPulse Report</h1>
          <p className="subtitle">No report loaded.</p>
          <p className="finding error" style={{ marginTop: 16 }}>
            {error}. Place a <code>report.json</code> next to this page or export one with{" "}
            <code>parquetpulse export-report</code>.
          </p>
        </div>
      </div>
    )
  }

  if (!report) {
    return (
      <div className="page">
        <div className="card panel">
          <p className="subtitle">Loading report...</p>
        </div>
      </div>
    )
  }

  const summary = report.summary
  const topLatency = [...(report.latency_quantiles || [])]
    .sort((a, b) => (b.p99_ms || 0) - (a.p99_ms || 0))
    .slice(0, 8)
  const findings = report.findings || []
  const errorCount = findings.filter((f) => f.severity === "error").length
  const warnCount = findings.filter((f) => f.severity === "warning").length

  return (
    <div className="page">
      <header className="topbar">
        <div>
          <div className="eyebrow">ParquetPulse / Static Observability Report</div>
          <h1>{report.label || "Pipeline Trace Report"}</h1>
          <p className="subtitle">
            DuckDB + Parquet diagnostics for pipeline traces. This view is generated from a static JSON
            artifact, so it loads instantly on GitHub Pages or Cloudflare Pages with no backend.
          </p>
        </div>
        <div className="meta">
          <div>{report.dataset ? shortPath(report.dataset) : "local dataset"}</div>
          <span className={`pill ${errorCount > 0 ? "error" : warnCount > 0 ? "warn" : ""}`}>
            {errorCount > 0
              ? `${errorCount} error finding${errorCount === 1 ? "" : "s"}`
              : warnCount > 0
                ? `${warnCount} warning${warnCount === 1 ? "" : "s"}`
                : "no critical findings"}
          </span>
        </div>
      </header>

      <section className="grid kpis">
        <div className="card kpi">
          <div className="kpi-label">Events</div>
          <div className="kpi-value">{formatNumber(summary.event_count)}</div>
          <div className="kpi-detail">{formatNumber(summary.event_name_count)} event names</div>
        </div>
        <div className="card kpi">
          <div className="kpi-label">Runs</div>
          <div className="kpi-value">{formatNumber(summary.run_count)}</div>
          <div className="kpi-detail">{summary.min_ts ? String(summary.min_ts).slice(0, 19) : "-"}</div>
        </div>
        <div className="card kpi">
          <div className="kpi-label">Errors</div>
          <div className="kpi-value">{formatNumber(summary.error_count)}</div>
          <div className="kpi-detail">from normalized status/error_code</div>
        </div>
        <div className="card kpi">
          <div className="kpi-label">Parquet Files</div>
          <div className="kpi-value">{formatNumber(report.files?.file_count || 0)}</div>
          <div className="kpi-detail">{formatNumber(report.files?.total_rows || 0)} rows on disk</div>
        </div>
        <div className="card kpi">
          <div className="kpi-label">Dataset Size</div>
          <div className="kpi-value">{(report.files?.total_size_mb || 0).toFixed(2)}</div>
          <div className="kpi-detail">MB total Parquet</div>
        </div>
        <div className="card kpi">
          <div className="kpi-label">Codecs</div>
          <div className="kpi-value" style={{ fontSize: 22 }}>
            {(report.files?.codecs || []).join(", ") || "-"}
          </div>
          <div className="kpi-detail">from file metadata</div>
        </div>
      </section>

      <section className="grid main-grid">
        <div className="card panel">
          <div className="panel-header">
            <div>
              <h2 className="panel-title">Stage latency (p99)</h2>
              <p className="panel-sub">Top event groups by p99 duration. Bars are scaled to the slowest group.</p>
            </div>
            <span className="pill">DuckDB quantiles</span>
          </div>
          <div className="chart">
            {topLatency.length === 0 && <div className="empty">No latency data.</div>}
            {topLatency.map((row) => {
              const ratio = (row.p99_ms || 0) / maxP99
              const cls = row.p99_ms >= 1000 ? "error" : row.p99_ms >= 250 ? "warn" : ""
              return (
                <div className="bar-row" key={row.group_key}>
                  <div className="bar-label" title={row.group_key}>
                    {row.group_key}
                  </div>
                  <div className="bar-track">
                    <div className={`bar-fill ${cls}`} style={{ width: `${Math.max(ratio * 100, 2)}%` }} />
                  </div>
                  <div className="bar-value">{formatMs(row.p99_ms)}</div>
                </div>
              )
            })}
          </div>
        </div>

        <div className="card panel">
          <div className="panel-header">
            <div>
              <h2 className="panel-title">Findings</h2>
              <p className="panel-sub">Bottlenecks, drift signals, and file-health checks.</p>
            </div>
            <span className="pill">{findings.length} total</span>
          </div>
          <div className="findings">
            {findings.length === 0 && <div className="empty">No findings detected.</div>}
            {findings.map((f, i) => (
              <div className={`finding ${f.severity === "error" ? "error" : f.severity === "warning" ? "warn" : ""}`} key={`${f.kind}-${i}`}>
                <div className="finding-top">
                  <span className={`severity ${f.severity}`}>{f.severity}</span>
                  <span className="finding-kind">{f.kind}</span>
                </div>
                <div className="finding-msg">{f.message}</div>
              </div>
            ))}
          </div>
        </div>
      </section>

      <section className="grid two-col">
        <div className="card panel">
          <div className="panel-header">
            <div>
              <h2 className="panel-title">Latency details</h2>
              <p className="panel-sub">Per event-name quantiles from DuckDB.</p>
            </div>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Event</th>
                  <th className="num">Count</th>
                  <th className="num">p50</th>
                  <th className="num">p95</th>
                  <th className="num">p99</th>
                  <th className="num">Max</th>
                </tr>
              </thead>
              <tbody>
                {topLatency.map((row) => (
                  <tr key={row.group_key}>
                    <td className="mono">{row.group_key}</td>
                    <td className="num">{formatNumber(row.event_count)}</td>
                    <td className="num">{formatMs(row.p50_ms)}</td>
                    <td className="num">{formatMs(row.p95_ms)}</td>
                    <td className="num">{formatMs(row.p99_ms)}</td>
                    <td className="num">{formatMs(row.max_ms)}</td>
                  </tr>
                ))}
                {topLatency.length === 0 && (
                  <tr>
                    <td colSpan={6} className="empty">No rows.</td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card panel">
          <div className="panel-header">
            <div>
              <h2 className="panel-title">Baseline vs candidate diff</h2>
              <p className="panel-sub">Regression gate output (p99/size/file-count thresholds).</p>
            </div>
            {report.diff && (
              <span className={`pill ${report.diff.has_regressions ? "error" : ""}`}>
                {report.diff.has_regressions ? "regressions found" : "clean"}
              </span>
            )}
          </div>
          {!report.diff && <div className="empty">No diff was provided. Export with <code>--baseline</code> to include one.</div>}
          {report.diff && (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Metric</th>
                    <th className="num">Baseline</th>
                    <th className="num">Candidate</th>
                    <th className="num">Delta</th>
                    <th className="num">Threshold</th>
                  </tr>
                </thead>
                <tbody>
                  {report.diff.regressions.length === 0 && (
                    <tr>
                      <td colSpan={5} className="empty">No regressions detected.</td>
                    </tr>
                  )}
                  {report.diff.regressions.map((r, i) => (
                    <tr key={`${r.metric}-${i}`}>
                      <td className="mono">{r.metric}</td>
                      <td className="num">{formatNumber(r.baseline as number)}</td>
                      <td className="num">{formatNumber(r.candidate as number)}</td>
                      <td className={`num ${(r.delta_pct || 0) > 0 ? "delta-pos" : "delta-neg"}`}>{formatDelta(r.delta_pct)}</td>
                      <td className="num">{r.threshold_pct}%</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </section>

      <section className="card panel">
        <div className="panel-header">
          <div>
            <h2 className="panel-title">Parquet file inspection</h2>
            <p className="panel-sub">File-level stats from the exported dataset (size, rows, row groups, codecs).</p>
          </div>
          <span className="pill">{report.files?.file_count || 0} files</span>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>File</th>
                <th className="num">Size (MB)</th>
                <th className="num">Rows</th>
                <th className="num">Row groups</th>
                <th>Codecs</th>
              </tr>
            </thead>
            <tbody>
              {(report.files?.files || []).map((f) => (
                <tr key={f.path}>
                  <td className="mono" title={f.path}>{shortPath(f.path)}</td>
                  <td className="num">{f.size_mb.toFixed(3)}</td>
                  <td className="num">{formatNumber(f.rows)}</td>
                  <td className="num">{formatNumber(f.row_groups)}</td>
                  <td className="mono">{(f.codecs || []).join(", ")}</td>
                </tr>
              ))}
              {(report.files?.files || []).length === 0 && (
                <tr><td colSpan={5} className="empty">No file details.</td></tr>
              )}
            </tbody>
          </table>
        </div>
      </section>

      <footer className="footer">
        <div>
          Built by ParquetPulse. Export with <code>parquetpulse export-report &lt;dataset&gt; --out web/public/report.json</code>.
        </div>
        <div>
          Static artifact. No backend. No lock-in.{summary.min_ts ? ` Window: ${String(summary.min_ts).slice(0, 19)}Z` : ""}
        </div>
      </footer>
    </div>
  )
}
