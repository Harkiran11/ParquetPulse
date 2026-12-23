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
  details?: Record<string, unknown> | null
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

type RooflineRow = {
  event_name: string
  kernel_category: string
  event_count: number
  duration_ms: number
  flops: number
  bytes_moved: number
  arithmetic_intensity: number
  ridge_point: number
  achieved_tflops: number
  achieved_gb_s: number
  bound: string
}

type FlameNode = {
  id: string
  name: string
  category: string
  track: string
  depth: number
  start_ms: number
  duration_ms: number
  exclusive_ms: number
  flops: number
  bytes_moved: number
  copy_bytes: number
  copy_direction: string | null
  children: FlameNode[]
}

type TimelineEvent = {
  id: string
  name: string
  category: string
  start_ms: number
  duration_ms: number
  bytes_moved: number
  copy_bytes: number
  copy_direction: string | null
}

type TimelineTrack = {
  name: string
  event_count: number
  total_ms: number
  events: TimelineEvent[]
}

type Flamegraph = {
  name: string
  event_count: number
  total_ms: number
  max_depth: number
  root: FlameNode | null
  tracks: TimelineTrack[]
}

type Report = {
  label?: string
  dataset?: string
  hardware?: string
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
  roofline?: RooflineRow[]
  copy_findings?: Finding[]
  flamegraph?: Flamegraph
  timeline?: TimelineTrack[]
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

type LayoutBar = {
  node: FlameNode
  left: number
  width: number
  row: number
}

type SortKey = "duration_ms" | "arithmetic_intensity" | "achieved_tflops" | "achieved_gb_s" | "event_name" | "bound"

function formatNumber(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) return "-"
  return new Intl.NumberFormat("en-US").format(value)
}

function formatCompact(value: number | null | undefined, suffix = ""): string {
  if (value === null || value === undefined || Number.isNaN(value)) return "-"
  if (value >= 1e9) return `${(value / 1e9).toFixed(2)} G${suffix}`
  if (value >= 1e6) return `${(value / 1e6).toFixed(2)} M${suffix}`
  if (value >= 1e3) return `${(value / 1e3).toFixed(1)} K${suffix}`
  return `${value.toFixed(value < 10 ? 2 : 0)}${suffix}`
}

function formatMs(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) return "-"
  return `${value.toFixed(3)} ms`
}

function formatDelta(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) return "n/a"
  const sign = value > 0 ? "+" : ""
  return `${sign}${value.toFixed(2)}%`
}

function shortPath(path: string): string {
  const parts = path.split("/")
  return parts.length > 3 ? `.../${parts.slice(-3).join("/")}` : path
}

function nodeTone(node: FlameNode, ridge: number): string {
  if (node.copy_bytes > 0 || node.copy_direction) return "copy"
  if (node.flops > 0 && node.bytes_moved > 0) {
    return node.flops / node.bytes_moved >= ridge ? "compute" : "memory"
  }
  if (node.category === "kernel" || node.category === "gemm" || node.category === "conv") return "compute"
  return "host"
}

function layoutFlame(root: FlameNode, out: LayoutBar[], left = 0, width = 100, row = 0): void {
  if (row > 8 || width < 0.15) return
  out.push({ node: root, left, width, row })
  const total = root.children.reduce((sum, child) => sum + child.duration_ms, 0)
  if (total <= 0) return
  let cursor = left
  for (const child of root.children) {
    const childWidth = (child.duration_ms / total) * width
    layoutFlame(child, out, cursor, childWidth, row + 1)
    cursor += childWidth
  }
}

function findNode(root: FlameNode | null, id: string): FlameNode | null {
  if (!root) return null
  if (root.id === id) return root
  for (const child of root.children) {
    const match = findNode(child, id)
    if (match) return match
  }
  return null
}

export function App() {
  const [report, setReport] = useState<Report | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [focusId, setFocusId] = useState<string | null>(null)
  const [hoverText, setHoverText] = useState<string | null>(null)
  const [windowRange, setWindowRange] = useState<[number, number] | null>(null)
  const [sortKey, setSortKey] = useState<SortKey>("duration_ms")
  const [sortDesc, setSortDesc] = useState(true)
  const [activeTab, setActiveTab] = useState<"flame" | "timeline">("flame")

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

  const ridge = report?.roofline?.[0]?.ridge_point ?? 153.02
  const timelineTotal = report?.flamegraph?.total_ms ?? 0
  const viewRange = windowRange ?? [0, timelineTotal || 1]

  const flameBars = useMemo(() => {
    if (!report?.flamegraph?.root) return []
    const focus = findNode(report.flamegraph.root, focusId ?? "") ?? report.flamegraph.root
    const bars: LayoutBar[] = []
    layoutFlame(focus, bars)
    return bars
  }, [report, focusId])

  const focusTrail = useMemo(() => {
    if (!report?.flamegraph?.root) return []
    const trail: FlameNode[] = []
    const walk = (node: FlameNode, target: string | null): boolean => {
      trail.push(node)
      if (target === null || node.id === target) return true
      for (const child of node.children) {
        if (walk(child, target)) return true
      }
      trail.pop()
      return false
    }
    const found = walk(report.flamegraph.root, focusId)
    if (!found) return [report.flamegraph.root]
    return trail
  }, [report, focusId])

  const rooflineRows = useMemo(() => {
    const rows = [...(report?.roofline ?? [])]
    rows.sort((a, b) => {
      const left = a[sortKey]
      const right = b[sortKey]
      const cmp = typeof left === "number" && typeof right === "number"
        ? left - right
        : String(left).localeCompare(String(right))
      return sortDesc ? -cmp : cmp
    })
    return rows
  }, [report, sortKey, sortDesc])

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
  const copyFindings = report.copy_findings || []
  const errorCount = findings.filter((f) => f.severity === "error").length
  const warnCount = findings.filter((f) => f.severity === "warning").length
  const memoryOps = (report.roofline || []).filter((r) => r.bound === "memory").length
  const computeOps = (report.roofline || []).filter((r) => r.bound === "compute").length
  const totalCopyBytes = (report.roofline || []).reduce((sum, r) => sum + (r.kernel_category === "copy" ? r.bytes_moved : 0), 0)

  const setSort = (key: SortKey) => {
    if (sortKey === key) setSortDesc(!sortDesc)
    else {
      setSortKey(key)
      setSortDesc(true)
    }
  }

  const zoomTimeline = (factor: number) => {
    const [start, end] = viewRange
    const span = end - start
    const center = (start + end) / 2
    const nextSpan = Math.max(span * factor, 0.02)
    const nextStart = Math.max(0, center - nextSpan / 2)
    const nextEnd = Math.min(timelineTotal || nextSpan, nextStart + nextSpan)
    setWindowRange([nextStart, Math.max(nextEnd, nextStart + 0.02)])
  }

  return (
    <div className="page">
      <header className="topbar">
        <div>
          <div className="eyebrow">ParquetPulse / Trace to Roofline Viewer</div>
          <h1>{report.label || "Pipeline Trace Report"}</h1>
          <p className="subtitle">
            DuckDB queries over normalized PyTorch and Neuron traces. Flamegraph, timeline,
            roofline classification, and copy findings all come from a static JSON artifact.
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
          <div className="kpi-label">Memory Bound</div>
          <div className="kpi-value">{formatNumber(memoryOps)}</div>
          <div className="kpi-detail">operators below ridge</div>
        </div>
        <div className="card kpi">
          <div className="kpi-label">Compute Bound</div>
          <div className="kpi-value">{formatNumber(computeOps)}</div>
          <div className="kpi-detail">ridge {ridge.toFixed(1)} FLOP/B</div>
        </div>
        <div className="card kpi">
          <div className="kpi-label">Copies</div>
          <div className="kpi-value">{formatCompact(totalCopyBytes, "B")}</div>
          <div className="kpi-detail">{copyFindings.length} copy findings</div>
        </div>
        <div className="card kpi">
          <div className="kpi-label">Parquet Files</div>
          <div className="kpi-value">{formatNumber(report.files?.file_count || 0)}</div>
          <div className="kpi-detail">{(report.files?.total_size_mb || 0).toFixed(3)} MB total</div>
        </div>
      </section>

      <section className="card panel profiler-panel">
        <div className="panel-header">
          <div>
            <h2 className="panel-title">Trace explorer</h2>
            <p className="panel-sub">
              Click a flame block to zoom into its subtree. Switch to the timeline to inspect track lanes
              and copy transfers.
            </p>
          </div>
          <div className="tab-row">
            <button
              className={activeTab === "flame" ? "tab active" : "tab"}
              onClick={() => setActiveTab("flame")}
            >
              Flamegraph
            </button>
            <button
              className={activeTab === "timeline" ? "tab active" : "tab"}
              onClick={() => setActiveTab("timeline")}
            >
              Timeline
            </button>
          </div>
        </div>

        {activeTab === "flame" && (
          <div>
            <div className="toolbar">
              <div className="breadcrumbs">
                {focusTrail.map((node, index) => (
                  <span key={node.id}>
                    {index > 0 && <span className="crumb-sep">/</span>}
                    <button className="crumb" onClick={() => setFocusId(node.id)}>
                      {node.name}
                    </button>
                  </span>
                ))}
              </div>
              <div className="legend">
                <span className="legend-item"><i className="swatch compute" />compute</span>
                <span className="legend-item"><i className="swatch memory" />memory</span>
                <span className="legend-item"><i className="swatch copy" />copy</span>
                <span className="legend-item"><i className="swatch host" />host</span>
              </div>
            </div>
            {flameBars.length === 0 && <div className="empty">No flamegraph data in this report.</div>}
            {flameBars.length > 0 && (
              <div className="flame-canvas" style={{ height: Math.max(...flameBars.map((b) => b.row)) * 27 + 34 }}>
                {flameBars.map((bar) => (
                  <button
                    key={`${bar.row}-${bar.node.id}`}
                    className={`flame-bar ${nodeTone(bar.node, ridge)}`}
                    style={{
                      left: `${bar.left}%`,
                      width: `max(${bar.width}%, 0.25%)`,
                      top: `${bar.row * 27}px`,
                    }}
                    title={`${bar.node.name}\n${bar.node.category} / ${bar.node.track}\n${formatMs(bar.node.duration_ms)} inclusive, ${formatMs(bar.node.exclusive_ms)} exclusive\n${formatCompact(bar.node.flops)} FLOPs, ${formatCompact(bar.node.bytes_moved, "B")}`}
                    onClick={() => setFocusId(bar.node.id)}
                    onMouseEnter={() =>
                      setHoverText(
                        `${bar.node.name} | ${bar.node.category} | ${formatMs(bar.node.duration_ms)} | ${formatCompact(bar.node.bytes_moved, "B")}`,
                      )
                    }
                    onMouseLeave={() => setHoverText(null)}
                  >
                    {bar.width > 4 ? bar.node.name : ""}
                  </button>
                ))}
              </div>
            )}
            <div className="hover-line">{hoverText || "Hover a block for details. Click to zoom into a subtree."}</div>
          </div>
        )}

        {activeTab === "timeline" && (
          <div>
            <div className="toolbar">
              <div className="breadcrumbs">
                <span className="pill">{report.timeline?.length || 0} tracks</span>
                <span className="meta-inline">window {formatMs(viewRange[0])} to {formatMs(viewRange[1])}</span>
              </div>
              <div className="button-row">
                <button className="tab" onClick={() => zoomTimeline(0.5)}>Zoom in</button>
                <button className="tab" onClick={() => zoomTimeline(2)}>Zoom out</button>
                <button className="tab" onClick={() => setWindowRange(null)}>Reset</button>
              </div>
            </div>
            <div className="timeline-axis">
              {[0, 0.25, 0.5, 0.75, 1].map((fraction) => (
                <span key={fraction} style={{ left: `${fraction * 100}%` }}>
                  {formatMs(viewRange[0] + (viewRange[1] - viewRange[0]) * fraction)}
                </span>
              ))}
            </div>
            {(report.timeline || []).map((track) => (
              <div className="timeline-lane" key={track.name}>
                <div className="lane-label" title={track.name}>{track.name}</div>
                <div className="lane-track">
                  {track.events.map((event) => {
                    const left = ((event.start_ms - viewRange[0]) / (viewRange[1] - viewRange[0])) * 100
                    const width = (event.duration_ms / (viewRange[1] - viewRange[0])) * 100
                    if (left > 100 || left + width < 0) return null
                    const tone = event.copy_bytes > 0 || event.copy_direction
                      ? "copy"
                      : event.category === "gemm" || event.category === "conv" || event.category === "kernel"
                        ? "compute"
                        : "host"
                    return (
                      <button
                        key={event.id}
                        className={`timeline-bar ${tone}`}
                        style={{
                          left: `${Math.max(left, 0)}%`,
                          width: `max(${Math.min(width, 100 - Math.max(left, 0))}%, 0.4%)`,
                        }}
                        title={`${event.name}\n${event.category}\nstart ${formatMs(event.start_ms)}, ${formatMs(event.duration_ms)}\n${formatCompact(event.copy_bytes || event.bytes_moved, "B")} ${event.copy_direction || ""}`}
                        onMouseEnter={() =>
                          setHoverText(
                            `${event.name} | ${event.category} | start ${formatMs(event.start_ms)} | ${formatMs(event.duration_ms)}${event.copy_direction ? ` | ${event.copy_direction}` : ""}`,
                          )
                        }
                        onMouseLeave={() => setHoverText(null)}
                        onClick={() =>
                          setWindowRange([
                            Math.max(0, event.start_ms - event.duration_ms * 0.5),
                            Math.min(timelineTotal, event.start_ms + event.duration_ms * 1.5),
                          ])
                        }
                      />
                    )
                  })}
                </div>
              </div>
            ))}
            {(report.timeline || []).length === 0 && <div className="empty">No timeline tracks in this report.</div>}
            <div className="hover-line">{hoverText || "Click a bar to zoom into its time window."}</div>
          </div>
        )}
      </section>

      <section className="grid main-grid">
        <div className="card panel">
          <div className="panel-header">
            <div>
              <h2 className="panel-title">Roofline classification</h2>
              <p className="panel-sub">
                Arithmetic intensity against the {report.hardware || "a100_80gb"} ridge point of {ridge.toFixed(2)} FLOP/byte.
              </p>
            </div>
            <span className="pill">DuckDB SQL</span>
          </div>
          <div className="table-wrap roofline-wrap">
            <table>
              <thead>
                <tr>
                  {(["event_name", "arithmetic_intensity", "bound", "duration_ms", "achieved_tflops", "achieved_gb_s"] as SortKey[]).map((key) => (
                    <th
                      key={key}
                      className={key === "event_name" ? "" : "num sortable"}
                      onClick={() => setSort(key)}
                    >
                      {key === "event_name" ? "Operator" : key === "arithmetic_intensity" ? "FLOP/B" : key === "bound" ? "Bound" : key === "duration_ms" ? "Duration (ms)" : key === "achieved_tflops" ? "TFLOPS" : "GB/s"}
                      {sortKey === key ? (sortDesc ? " v" : " ^") : ""}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {rooflineRows.map((row) => (
                  <tr key={`${row.event_name}-${row.kernel_category}`}>
                    <td className="mono" title={`${row.kernel_category}, n=${row.event_count}`}>{row.event_name}</td>
                    <td className="num">{row.arithmetic_intensity.toFixed(2)}</td>
                    <td className="num"><span className={`bound ${row.bound}`}>{row.bound}</span></td>
                    <td className="num">{row.duration_ms.toFixed(3)}</td>
                    <td className="num">{row.achieved_tflops.toFixed(3)}</td>
                    <td className="num">{row.achieved_gb_s.toFixed(2)}</td>
                  </tr>
                ))}
                {rooflineRows.length === 0 && (
                  <tr><td colSpan={6} className="empty">No operator work estimates in this report.</td></tr>
                )}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card panel">
          <div className="panel-header">
            <div>
              <h2 className="panel-title">Copy findings</h2>
              <p className="panel-sub">Inefficient host to device transfers and small packet patterns.</p>
            </div>
            <span className={`pill ${copyFindings.length > 0 ? "warn" : ""}`}>
              {copyFindings.length} findings
            </span>
          </div>
          <div className="findings">
            {copyFindings.length === 0 && <div className="empty">No copy inefficiencies detected.</div>}
            {copyFindings.map((f, i) => (
              <div className="finding warn" key={`${f.kind}-${i}`}>
                <div className="finding-top">
                  <span className="severity warning">{f.severity}</span>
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
