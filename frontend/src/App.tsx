import { useState, useEffect } from 'react'
import { ThemeProvider } from 'next-themes'

interface Alert {
  id: string
  agency: string
  routes: string[]
  header: string
  description: string
  cause: string
  effect: string
  is_active: boolean
}

interface Schedule {
  agency: string
  route_id: string
  route_name: string
  origin: string
  destination: string
  departure_time: number
  arrival_time: number | null
  duration_min: number | null
}

interface Line {
  id: string
  name: string
  stations?: string[]
}

// PATH route→station data matches data/path_routes.json
const PATH_LINES: Line[] = [
  { id: 'NWK_WTC', name: 'Newark – World Trade Center', stations: ['Newark', 'Harrison', 'Journal Square', 'Grove Street', 'Exchange Place', 'World Trade Center'] },
  { id: 'HOB_WTC', name: 'Hoboken – World Trade Center', stations: ['Hoboken', 'Newport', 'World Trade Center'] },
  { id: 'JSQ_33',  name: 'Journal Square – 33 St',      stations: ['Journal Square', 'Grove Street', 'Christopher St', '9 St', '14 St', '23 St', '33 St'] },
  { id: 'HOB_33',  name: 'Hoboken – 33 St',             stations: ['Hoboken', 'Christopher St', '9 St', '23 St', '33 St'] },
]

function AlertModal({ alert, onClose }: { alert: Alert; onClose: () => void }) {
  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50"
      onClick={onClose}
    >
      <div
        className="bg-card border border-border rounded-lg p-6 max-w-lg w-full mx-4 shadow-xl"
        onClick={e => e.stopPropagation()}
      >
        <div className="mb-3">
          <p className="text-xs text-muted-foreground">{alert.agency}</p>
          {alert.routes?.length > 0 && (
            <p className="text-sm font-semibold text-primary mt-0.5">
              {alert.routes.join(', ')}
            </p>
          )}
          <h3 className="text-base font-semibold mt-2 leading-snug">{alert.header}</h3>
        </div>
        {alert.description && (
          <div className="max-h-56 overflow-y-auto mb-4 pr-1">
            <p className="text-sm text-muted-foreground whitespace-pre-wrap leading-relaxed">
              {alert.description}
            </p>
          </div>
        )}
        {(alert.cause || alert.effect) && (
          <p className="text-xs text-muted-foreground mb-4">
            {[alert.cause, alert.effect].filter(Boolean).join(' · ')}
          </p>
        )}
        <button
          onClick={onClose}
          className="px-4 py-2 text-sm rounded bg-primary text-primary-foreground hover:opacity-90"
        >
          ← Back
        </button>
      </div>
    </div>
  )
}

function LineInput({ agency, onSelect }: {
  agency: string
  onSelect: (line: Line | null) => void
}) {
  const [query, setQuery] = useState('')
  const [allLines, setAllLines] = useState<Line[]>([])
  const [suggestions, setSuggestions] = useState<Line[]>([])
  const [open, setOpen] = useState(false)
  const [chosen, setChosen] = useState(false)

  useEffect(() => {
    if (agency === 'path') {
      setAllLines(PATH_LINES)
      return
    }
    fetch(`/api/lines/${encodeURIComponent(agency)}`)
      .then(r => r.json())
      .then(data => setAllLines(Array.isArray(data) ? data : []))
      .catch(() => setAllLines([]))
  }, [agency])

  function filtered(q: string) {
    const lower = q.toLowerCase()
    return (lower ? allLines.filter(l => l.name.toLowerCase().includes(lower)) : allLines).slice(0, 10)
  }

  function handleInput(val: string) {
    setQuery(val)
    setChosen(false)
    onSelect(null)
    setSuggestions(filtered(val))
    setOpen(true)
  }

  function handleFocus() {
    if (!chosen) {
      setSuggestions(filtered(query))
      setOpen(true)
    }
  }

  function pick(line: Line) {
    setQuery(line.name)
    setSuggestions([])
    setChosen(true)
    setOpen(false)
    onSelect(line)
  }

  return (
    <div className="relative">
      <input
        type="text"
        value={query}
        placeholder="Search train line…"
        onChange={e => handleInput(e.target.value)}
        onFocus={handleFocus}
        onBlur={() => setTimeout(() => setOpen(false), 150)}
        className="w-full border border-border rounded px-3 py-2 text-sm bg-background"
      />
      {open && suggestions.length > 0 && (
        <ul className="absolute z-10 w-full bg-card border border-border rounded mt-1 max-h-48 overflow-y-auto shadow-lg">
          {suggestions.map(l => (
            <li key={l.id}>
              <button
                type="button"
                onClick={() => pick(l)}
                className="w-full text-left px-3 py-2 text-sm hover:bg-accent hover:text-accent-foreground"
              >
                {l.name}
              </button>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

function StationInput({ agency, placeholder, onSelect, allowedStations, routeId }: {
  agency: string
  placeholder: string
  onSelect: (name: string) => void
  allowedStations?: string[]
  routeId?: string
}) {
  const [query, setQuery] = useState('')
  const [suggestions, setSuggestions] = useState<{ id: string; name: string }[]>([])
  const [chosen, setChosen] = useState(false)

  useEffect(() => {
    if (!agency || query.length < 2 || chosen) {
      setSuggestions([])
      return
    }

    if (allowedStations) {
      const lower = query.toLowerCase()
      setSuggestions(
        allowedStations
          .filter(s => s.toLowerCase().includes(lower))
          .map(s => ({ id: s, name: s }))
          .slice(0, 8)
      )
      return
    }

    const timer = setTimeout(async () => {
      try {
        const params = new URLSearchParams({ search: query, limit: '8' })
        if (routeId) params.set('route_id', routeId)
        const res = await fetch(
          `/api/stations/${encodeURIComponent(agency)}?${params}`
        )
        if (res.ok) {
          const data = await res.json()
          setSuggestions(Array.isArray(data) ? data : [])
        }
      } catch {}
    }, 300)
    return () => clearTimeout(timer)
  }, [query, agency, chosen, allowedStations, routeId])

  function pick(name: string) {
    setQuery(name)
    setSuggestions([])
    setChosen(true)
    onSelect(name)
  }

  return (
    <div className="relative">
      <input
        type="text"
        value={query}
        placeholder={placeholder}
        onChange={e => { setQuery(e.target.value); setChosen(false); onSelect('') }}
        onBlur={() => setTimeout(() => setSuggestions([]), 150)}
        className="w-full border border-border rounded px-3 py-2 text-sm bg-background"
      />
      {suggestions.length > 0 && (
        <ul className="absolute z-10 w-full bg-card border border-border rounded mt-1 max-h-48 overflow-y-auto shadow-lg">
          {suggestions.map(s => (
            <li key={s.id}>
              <button
                type="button"
                onClick={() => pick(s.name)}
                className="w-full text-left px-3 py-2 text-sm hover:bg-accent hover:text-accent-foreground"
              >
                {s.name}
              </button>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

export default function App() {
  const [alertAgency, setAlertAgency] = useState('mta')
  const [alertRoute, setAlertRoute] = useState('')
  const [alerts, setAlerts] = useState<Alert[]>([])
  const [alertsLoading, setAlertsLoading] = useState(false)
  const [alertsError, setAlertsError] = useState('')
  const [alertsQueried, setAlertsQueried] = useState(false)
  const [alertPage, setAlertPage] = useState(0)
  const [alertTotal, setAlertTotal] = useState(0)
  const [selectedAlert, setSelectedAlert] = useState<Alert | null>(null)

  // Capture agency + route at fetch time so pagination uses the same filters.
  const [activeAgency, setActiveAgency] = useState('mta')
  const [activeRoute, setActiveRoute] = useState('')

  const [schedAgency, setSchedAgency] = useState('path')
  const [selectedLine, setSelectedLine] = useState<Line | null>(null)
  const [originName, setOriginName] = useState('')
  const [destinationName, setDestinationName] = useState('')
  const [schedules, setSchedules] = useState<Schedule[]>([])
  const [schedLoading, setSchedLoading] = useState(false)
  const [schedError, setSchedError] = useState('')
  const [schedQueried, setSchedQueried] = useState(false)

  async function fetchAlerts(agency: string, route: string, page: number) {
    setAlertsLoading(true)
    setAlertsError('')
    setAlerts([])
    try {
      const params = new URLSearchParams({ limit: '10', offset: String(page * 10) })
      if (agency) params.set('agency', agency)
      if (route) params.set('route', route.trim())
      const res = await fetch(`/api/alerts?${params}`)
      if (!res.ok) throw new Error()
      const data = await res.json()
      setAlerts(data.alerts ?? [])
      setAlertTotal(data.total ?? 0)
      setAlertPage(page)
    } catch {
      setAlertsError('Failed to load alerts.')
    } finally {
      setAlertsLoading(false)
    }
  }

  async function submitAlerts(e: React.FormEvent) {
    e.preventDefault()
    setAlertsQueried(true)
    setActiveAgency(alertAgency)
    setActiveRoute(alertRoute)
    await fetchAlerts(alertAgency, alertRoute, 0)
  }

  async function submitSchedules(e: React.FormEvent) {
    e.preventDefault()
    if (!selectedLine) {
      setSchedError('Select a transit line first.')
      return
    }
    if (!originName || !destinationName) {
      setSchedError('Select both origin and destination from the suggestions.')
      return
    }
    setSchedLoading(true)
    setSchedError('')
    setSchedQueried(true)
    setSchedules([])
    try {
      const params = new URLSearchParams({
        agency: schedAgency,
        line: selectedLine.id,
        origin: originName,
        destination: destinationName,
        limit: '20',
        offset: '0',
      })
      const res = await fetch(`/api/schedules?${params}`)
      if (!res.ok) throw new Error()
      const data = await res.json()
      setSchedules(data.schedules ?? [])
    } catch {
      setSchedError('Failed to load arrivals.')
    } finally {
      setSchedLoading(false)
    }
  }

  function fmtTime(unix: number | null) {
    if (!unix) return '—'
    return new Date(unix * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
  }

  const totalPages = Math.ceil(alertTotal / 10)
  const pageStart = alertTotal === 0 ? 0 : alertPage * 10 + 1
  const pageEnd = alertPage * 10 + alerts.length

  return (
    <ThemeProvider attribute="class" defaultTheme="system" enableSystem>
      {selectedAlert && (
        <AlertModal alert={selectedAlert} onClose={() => setSelectedAlert(null)} />
      )}

      <div className="min-h-screen bg-background text-foreground">
        <header className="border-b border-border px-6 py-4">
          <h1 className="text-2xl font-bold tracking-tight">Transit Dashboard</h1>
          <p className="text-sm text-muted-foreground">NJ Transit · PATH · MTA</p>
        </header>

        <main className="grid grid-cols-1 gap-6 p-6 md:grid-cols-2">

          <section className="rounded-lg border border-border bg-card p-4 text-card-foreground">
            <h2 className="mb-4 text-lg font-semibold">Service Alerts</h2>

            <form onSubmit={submitAlerts} className="space-y-2 mb-4">
              <div className="flex gap-2">
                <select
                  value={alertAgency}
                  onChange={e => setAlertAgency(e.target.value)}
                  className="flex-1 border border-border rounded px-3 py-2 text-sm bg-background"
                >
                  <option value="">All agencies</option>
                  <option value="mta">MTA Subway / Bus</option>
                  <option value="lirr">LIRR</option>
                  <option value="metro">Metro-North</option>
                  <option value="njt">NJ Transit Rail</option>
                  <option value="path">PATH</option>
                </select>
                <button
                  type="submit"
                  disabled={alertsLoading}
                  className="px-4 py-2 text-sm rounded bg-primary text-primary-foreground hover:opacity-90 disabled:opacity-50"
                >
                  Search
                </button>
              </div>
              <input
                type="text"
                value={alertRoute}
                placeholder="Filter by line (e.g. Q, L, Babylon Branch)"
                onChange={e => setAlertRoute(e.target.value)}
                className="w-full border border-border rounded px-3 py-2 text-sm bg-background"
              />
            </form>

            {alertsLoading && <p className="text-sm text-muted-foreground">Loading...</p>}
            {alertsError && <p className="text-sm text-destructive">{alertsError}</p>}
            {!alertsLoading && !alertsError && alertsQueried && alerts.length === 0 && (
              <p className="text-sm text-muted-foreground">No alerts found.</p>
            )}
            {!alertsLoading && !alertsQueried && (
              <p className="text-sm text-muted-foreground">Select an agency and click Search.</p>
            )}

            <ul className="space-y-3 mt-2">
              {alerts.map(a => (
                <li
                  key={a.id}
                  onClick={() => setSelectedAlert(a)}
                  className="rounded border border-border p-3 cursor-pointer hover:bg-accent hover:text-accent-foreground transition-colors"
                >
                  <div className="flex justify-between text-xs text-muted-foreground mb-1">
                    <span>{a.agency}</span>
                    {a.routes?.length > 0 && (
                      <span>{a.routes.slice(0, 6).join(', ')}</span>
                    )}
                  </div>
                  <p className="text-sm font-medium leading-snug">{a.header}</p>
                  {a.description && (
                    <p className="text-xs text-muted-foreground mt-1 line-clamp-3">{a.description}</p>
                  )}
                  {(a.cause || a.effect) && (
                    <p className="text-xs text-muted-foreground mt-1">
                      {[a.cause, a.effect].filter(Boolean).join(' · ')}
                    </p>
                  )}
                </li>
              ))}
            </ul>

            {alertsQueried && !alertsLoading && alertTotal > 0 && (
              <div className="flex items-center justify-between mt-4">
                <button
                  onClick={() => fetchAlerts(activeAgency, activeRoute, alertPage - 1)}
                  disabled={alertPage === 0}
                  className="px-3 py-1 text-sm rounded border border-border disabled:opacity-40 hover:bg-accent hover:text-accent-foreground transition-colors"
                >
                  ← Prev
                </button>
                <span className="text-xs text-muted-foreground">
                  {pageStart}–{pageEnd} of {alertTotal}
                </span>
                <button
                  onClick={() => fetchAlerts(activeAgency, activeRoute, alertPage + 1)}
                  disabled={alertPage + 1 >= totalPages}
                  className="px-3 py-1 text-sm rounded border border-border disabled:opacity-40 hover:bg-accent hover:text-accent-foreground transition-colors"
                >
                  Next →
                </button>
              </div>
            )}
          </section>

          <section className="rounded-lg border border-border bg-card p-4 text-card-foreground">
            <h2 className="mb-4 text-lg font-semibold">Arrivals</h2>

            <form onSubmit={submitSchedules} className="space-y-2 mb-4">
              <select
                value={schedAgency}
                onChange={e => {
                  setSchedAgency(e.target.value)
                  setSelectedLine(null)
                  setOriginName('')
                  setDestinationName('')
                  setSchedules([])
                  setSchedError('')
                  setSchedQueried(false)
                }}
                className="w-full border border-border rounded px-3 py-2 text-sm bg-background"
              >
                <option value="path">PATH</option>
                <option value="subway">MTA Subway</option>
                <option value="lirr">LIRR</option>
                <option value="mnr">Metro-North</option>
                <option value="njt">NJ Transit Rail</option>
              </select>

              <LineInput
                key={`line-${schedAgency}`}
                agency={schedAgency}
                onSelect={line => {
                  setSelectedLine(line)
                  setOriginName('')
                  setDestinationName('')
                }}
              />

              <StationInput
                key={`origin-${schedAgency}-${selectedLine?.id ?? ''}`}
                agency={schedAgency}
                placeholder="Origin station"
                onSelect={setOriginName}
                allowedStations={selectedLine?.stations}
                routeId={selectedLine && schedAgency !== 'path' ? selectedLine.id : undefined}
              />
              <StationInput
                key={`dest-${schedAgency}-${selectedLine?.id ?? ''}`}
                agency={schedAgency}
                placeholder="Destination station"
                onSelect={setDestinationName}
                allowedStations={selectedLine?.stations}
                routeId={selectedLine && schedAgency !== 'path' ? selectedLine.id : undefined}
              />

              <button
                type="submit"
                disabled={schedLoading}
                className="w-full px-4 py-2 text-sm rounded bg-primary text-primary-foreground hover:opacity-90 disabled:opacity-50"
              >
                Search Arrivals
              </button>
            </form>

            {schedLoading && <p className="text-sm text-muted-foreground">Loading...</p>}
            {schedError && <p className="text-sm text-destructive">{schedError}</p>}
            {!schedLoading && !schedError && schedQueried && schedules.length === 0 && (
              <p className="text-sm text-muted-foreground">No upcoming arrivals found.</p>
            )}
            {!schedLoading && !schedQueried && !schedError && (
              <p className="text-sm text-muted-foreground">
                Select a line, then type a station name to see suggestions.
              </p>
            )}

            <ul className="space-y-2 mt-2 max-h-96 overflow-y-auto pr-1">
              {schedules.map((s, i) => (
                <li key={i} className="rounded border border-border p-3 flex justify-between items-center">
                  <div>
                    <p className="text-sm font-medium">{s.route_name || s.route_id}</p>
                    <p className="text-xs text-muted-foreground">{s.origin} → {s.destination}</p>
                  </div>
                  <div className="text-right">
                    <p className="text-sm font-medium">{fmtTime(s.departure_time)}</p>
                    {s.duration_min != null && (
                      <p className="text-xs text-muted-foreground">{s.duration_min} min</p>
                    )}
                  </div>
                </li>
              ))}
            </ul>
          </section>

        </main>
      </div>
    </ThemeProvider>
  )
}
