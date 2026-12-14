#!/usr/bin/env python3
"""
agg_metrics_loader.py - airpax aggregation metrics, CDC store -> agg_monitor tables.

One script, run from the tools pod (or a CronJob later). Reads the CDC store
read-only, works out the aggregation measures, and loads them into the
agg_monitor schema in the metrics DB in ONE transaction per run.

Modes
  check      connect to both DBs, check the columns this script relies on
  inspect    show the SHAPE of one cdc_movement.movement payload (key names,
             value types and lengths only - no values) so field names can be set
  hourly     snapshot of departures from 2h ago to 72h ahead
             -> run_log, summary_snapshot, flight_snapshot
  postdep    flights that departed 10-25 mins ago, one run per flight
             -> run_log, flight_snapshot, booking_detail, movement_detail, movement_pair
             (detail kept for problem bookings, and any booking in a DOB/doc pair)
  retention  delete old runs (13 months summary, 30 days hourly flight rows,
             90 days detail); everything cascades from run_log
  selftest   dummy data only, no DB needed

Sources (CDC store, via PSQL_CMD, default the cdc-db alias)
  mma_ms.airpax_aggregation_keys  bookings, movements, pax, name/DOB/doc, superceded_by
  mma_ms.cdc_movement             movement payload: SOFT-DELETE marker, flight, carrier, ports
  mma_ms.cdc_lookup               POLE ids (postdep only)

Target (metrics DB)
  METRICS_HOST, METRICS_DB (mmametricsdb), METRICS_USER (agg_owner),
  METRICS_PASSWORD (asked for if not set). Only passed to the metrics psql.

Privacy
  Names, DOBs and document numbers are only compared inside the CDC store query
  results in memory. Nothing personal is written. Booking movement ids and movement
  ids are stored as they are in Cerberus (they are already system hashes, agreed with
  Rob 11/12) so they can be searched in Cerberus, which still checks access. POLE ids
  point at a person, so they are HMAC-SHA256 hashed with AGG_HASH_SALT (keep it
  secret and fixed). Hourly mode never reads names/DOB/docs out of the database at
  all - only present/absent flags.

Examples
  export AGG_ENV=SIT AGG_HASH_SALT='...' METRICS_HOST=mmametricsdb.cluster-....rds.amazonaws.com
  python3 agg_metrics_loader.py check
  python3 agg_metrics_loader.py hourly --dry-run
  python3 agg_metrics_loader.py hourly
  python3 agg_metrics_loader.py postdep
  python3 agg_metrics_loader.py retention --dry-run
"""
import argparse, csv, getpass, hashlib, hmac, io, json, os, re, shutil, subprocess, sys, tempfile, time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

VERSION = 'agg_metrics_loader 1.2'
UTC = timezone.utc
ID_OK = re.compile(r'^[A-Za-z0-9:=/_.\-]+$')

# key names inside the binary cdc_movement.movement payload (RUNLOG rows). Each value follows its key as
# <length byte><value>. Checked in order, first valid value wins. Override with --field name=key1,key2
FIELD_KEYS = {
    'flight':    ['flightSummary.flightCode', 'travelSegment.flightCode', 'flightDetails.flightId'],
    'carrier':   ['flightSummary.airlineCode', 'splitPnrData.carrierCode'],
    'dep_port':  ['flightSummary.flightDepartureAirport', 'departure_iataCode', 'flightDetails.departureAirport'],
    'arr_port':  ['flightSummary.flightArrivalAirport', 'arrival_iataCode', 'flightDetails.arrivalAirport'],
    'arr_dt':    ['flightDetails.arrivalDateTime'],
    'arr_date':  ['flightSummary.flightArrivalDate'],
    'arr_time':  ['flightSummary.flightArrivalTime'],
    'event':     ['flightDetails.eventCode'],          # API message type: CI = check-in, DC = departure confirmed
}
RAIL_PORTS = {'QQS', 'XPG', 'ZYR', 'XQE', 'QQA', 'XHN', 'XRF'}   # Eurostar stations, filtered out with carrier 9F
EXCLUDE_CARRIERS = {'9F'}

DEP_BUCKETS = [(72, '01 72h+'), (48, '02 48-72h'), (24, '03 24-48h'), (12, '04 12-24h'), (6, '05 6-12h'),
               (4, '06 4-6h'), (2, '07 2-4h'), (0, '08 0-2h'), (-2, '09 Dep 0-2h ago')]

def log(*a):
    print('[%s]' % datetime.now(UTC).strftime('%H:%M:%S'), *a, file=sys.stderr, flush=True)

def clean(x, n=400):
    return re.sub(r'\s+', ' ', str(x))[:n]

def bucket(hrs, dep=True):
    if hrs is None:
        return 'UNKNOWN'
    for lo, lab in DEP_BUCKETS:
        if hrs >= lo:
            return lab if dep else lab.replace('Dep', 'Arr')
    return '10 Dep 2h+ ago' if dep else '10 Arr 2h+ ago'

def parse_ts(v):
    if not v:
        return None
    v = str(v).strip().replace('T', ' ').replace('Z', '+00:00')
    for fmt in ('%Y-%m-%d %H:%M:%S%z', '%Y-%m-%d %H:%M:%S.%f%z', '%Y-%m-%d %H:%M%z',
                '%Y-%m-%d %H:%M:%S', '%Y-%m-%d %H:%M:%S.%f', '%Y-%m-%d %H:%M'):
        try:
            d = datetime.strptime(v if '%z' not in fmt or re.search(r'[+-]\d\d:?\d\d$', v) else v + '+00:00', fmt)
            return d if d.tzinfo else d.replace(tzinfo=UTC)
        except ValueError:
            continue
    m = re.match(r'(\d{4}-\d\d-\d\d[ T]\d\d:\d\d(:\d\d)?)', v)
    return parse_ts(m.group(1)) if m and m.group(1) != v else None

def ts(d):
    return d.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S+00')

def norm_flight(value, carrier=None):
    v = re.sub(r'\s+', '', str(value or '')).upper()
    m = re.match(r'^([A-Z0-9]{2})0*(\d{1,4})([A-Z]?)$', v)
    if m and not v.isdigit():
        return '%s%04d%s' % (m.group(1), int(m.group(2)), m.group(3))
    if v.isdigit() and carrier and 1 <= len(v) <= 4:
        return '%s%04d' % (str(carrier).upper()[:2], int(v))
    return None

ICAO_COUNTRY = {
    'EG': 'GB', 'EI': 'IE', 'LF': 'FR', 'ED': 'DE', 'ET': 'DE', 'EH': 'NL', 'EB': 'BE', 'EL': 'LU', 'LE': 'ES',
    'LP': 'PT', 'LI': 'IT', 'LS': 'CH', 'LO': 'AT', 'EK': 'DK', 'EN': 'NO', 'ES': 'SE', 'EF': 'FI', 'BI': 'IS',
    'EP': 'PL', 'LK': 'CZ', 'LH': 'HU', 'LR': 'RO', 'LB': 'BG', 'LG': 'GR', 'LT': 'TR', 'LC': 'CY', 'LM': 'MT',
    'LD': 'HR', 'LJ': 'SI', 'LZ': 'SK', 'EY': 'LT', 'EV': 'LV', 'EE': 'EE', 'LY': 'RS', 'LW': 'MK', 'LA': 'AL',
    'OM': 'AE', 'OT': 'QA', 'OE': 'SA', 'OB': 'BH', 'OK': 'KW', 'OO': 'OM', 'OJ': 'JO', 'LL': 'IL', 'HE': 'EG',
    'VI': 'IN', 'VA': 'IN', 'VO': 'IN', 'VE': 'IN', 'OP': 'PK', 'VG': 'BD', 'VC': 'LK', 'VT': 'TH', 'WS': 'SG',
    'WM': 'MY', 'VH': 'HK', 'RJ': 'JP', 'RK': 'KR', 'ZB': 'CN', 'ZS': 'CN', 'ZG': 'CN', 'DN': 'NG', 'DG': 'GH',
    'HK': 'KE', 'FA': 'ZA', 'GM': 'MA', 'DT': 'TN', 'DA': 'DZ', 'MM': 'MX', 'SB': 'BR', 'SA': 'AR', 'MK': 'JM',
    'TB': 'BB', 'MD': 'DO', 'MU': 'CU', 'NZ': 'NZ', 'UU': 'RU', 'UK': 'UA',
}
ICAO_ONE = {'K': 'US', 'C': 'CA', 'Y': 'AU'}

def country(port):
    p = re.sub(r'[^A-Za-z]', '', str(port or '')).upper()
    if len(p) == 5:
        return p[:2]
    if len(p) == 4:
        return ICAO_COUNTRY.get(p[:2]) or ICAO_ONE.get(p[0], 'UNKNOWN')
    return 'UNKNOWN'

def bare(mid):
    return mid.split('S=', 1)[1] if 'S=' in mid else mid

def truthy(v):
    return str(v).lower() in ('t', 'true', '1', 'y', 'yes')

def in_list(ids):
    ids = [i for i in ids if i and ID_OK.match(i)]
    return ','.join("'%s'" % i for i in ids) or "''"

def chunks(seq, n):
    seq = list(seq)
    for i in range(0, len(seq), n):
        yield seq[i:i + n]

class Hasher:
    def __init__(self, salt):
        self.salt = (salt or '').encode()
    def __call__(self, v, prefix):
        if v in (None, ''):
            return None
        return prefix + hmac.new(self.salt, str(v).encode(), hashlib.sha256).hexdigest()[:16]

# ---------------------------------------------------------------- source (CDC store)

class Source:
    def __init__(self, psql_cmd):
        self.cmd = psql_cmd
        self.payload_expr = None

    def query(self, sql):
        # a marker first column finds the real header even if the cdc-db wrapper prints banner lines first
        full = 'COPY (SELECT 1 AS agg_hdr_marker, q.* FROM (%s) q) TO STDOUT WITH CSV HEADER;\n' % sql.strip().rstrip(';')
        base = self.cmd + ' -X -q -v ON_ERROR_STOP=1'
        p = subprocess.run(base, shell=True, input=full, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           universal_newlines=True)
        if p.returncode == 127 or 'command not found' in p.stderr:
            p = subprocess.run(['bash', '-ic', base], input=full, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, universal_newlines=True)
        if p.returncode != 0:
            raise RuntimeError('CDC query failed: ' + clean(p.stderr))
        out = p.stdout
        i = out.find('agg_hdr_marker,')
        if i < 0:
            raise RuntimeError('CDC query returned no header line: %r' % out[:80])
        rows = list(csv.DictReader(io.StringIO(out[i:])))
        for r in rows:
            r.pop('agg_hdr_marker', None)
        return rows

    def setup(self):
        rows = self.query("SELECT table_name, column_name, data_type FROM information_schema.columns "
                          "WHERE table_schema = 'mma_ms' AND table_name IN "
                          "('airpax_aggregation_keys','cdc_movement','cdc_lookup')")
        cols = defaultdict(dict)
        for r in rows:
            cols[r['table_name']][r['column_name']] = r['data_type']
        need = {'airpax_aggregation_keys': ['movement_id', 'booking_movement_id', 'data_source', 'num_of_passengers',
                                            'scheduled_departure_timestamp', 'full_name', 'date_of_birth',
                                            'document_numbers', 'passenger_ref'],
                'cdc_movement': ['movement_id', 'movement', 'svx_id', 'booking_movement_id', 'data_source'],
                'cdc_lookup': ['movement_id', 'pole_id']}
        missing = ['%s.%s' % (t, c) for t, cs in need.items() for c in cs if c not in cols.get(t, {})]
        mtype = cols.get('cdc_movement', {}).get('movement', 'text')
        # escape encoding never fails on binary; ASCII text (keys, values, SOFT-DELETE) stays readable
        self.payload_expr = "encode(c.movement, 'escape')" if mtype == 'bytea' else 'c.movement::text'
        self.sd_needle = "convert_to('SOFT-DELETE', 'UTF8')" if mtype == 'bytea' else "'SOFT-DELETE'"
        self.doc_is_array = cols.get('airpax_aggregation_keys', {}).get('document_numbers', '') == 'ARRAY'
        kcols = cols.get('airpax_aggregation_keys', {})
        self.sup_col = next((c for c in ('superceded_by', 'superseded_by') if c in kcols), None)
        self.has_sup = bool(self.sup_col)
        return missing, mtype

def payload_sql(fields, expr):
    """json array of [key, length byte + code-like value] for every field key in the payload (checked in python)."""
    keys = sorted({k for ks in fields.values() for k in ks}, key=len, reverse=True)
    alt = '|'.join(re.escape(k) for k in keys)
    # length byte + something shaped like a date, a code or a flight number; stops short of the next key
    val = (r"\d{4}-\d\d-\d\d(?:[ T]\d\d:\d\d(?::\d\d)?)?|Non Std Location|[A-Z0-9]{2,3} ?[0-9]{1,4}[A-Z]?"
           r"|[A-Z]{2,5}|[A-Z0-9]{2,3}|\d\d:?\d\d")
    pat = "'(%s)(.(?:%s))'" % (alt.replace("'", "''"), val)
    return ("(SELECT json_agg(json_build_array(r[1], r[2])) FROM regexp_matches(%s, %s, 'g') r)" % (expr, pat))

RUNLOG_JOIN = ("c.data_source IN ('RUNLOGAPIDQ', 'RUNLOGPNR') AND c.booking_movement_id = {b}.booking_movement_id "
               "AND c.movement_id IN ('APIDQ:S=' || {b}.movement_id, 'PNR:S=' || {b}.movement_id)")

def movement_sql(src, start, end, fields, booking_ids=None):
    """one row per movement: flags only (no names/DOB/docs leave the DB), plus payload-derived flight info."""
    doc_p = ("coalesce(array_length(k.document_numbers, 1), 0) > 0" if src.doc_is_array
             else "coalesce(k.document_numbers::text, '') NOT IN ('', '{}', '[]')")
    where = ("k.scheduled_departure_timestamp >= '%s' AND k.scheduled_departure_timestamp < '%s'" % (ts(start), ts(end)))
    if booking_ids is not None:
        where += ' AND k.booking_movement_id IN (%s)' % in_list(booking_ids)
    sup = 'max(k.%s)' % src.sup_col if getattr(src, 'sup_col', None) else 'NULL::text'
    kv = payload_sql(fields, src.payload_expr)
    return f"""
WITH m AS (
    SELECT k.movement_id, k.booking_movement_id,
           bool_or(k.data_source NOT ILIKE '%%PNR%%') AS has_api,
           bool_or(k.data_source ILIKE '%%PNR%%')     AS has_pnr,
           count(*)                                    AS msgs,
           max(k.num_of_passengers)                    AS pax,
           min(k.scheduled_departure_timestamp)        AS sched_dep,
           bool_or(coalesce(k.full_name, '') <> '')              AS name_p,
           bool_or(coalesce(k.date_of_birth::text, '') <> '')    AS dob_p,
           bool_or({doc_p})                                      AS doc_p,
           bool_or(coalesce(k.passenger_ref, '') <> '')          AS ref_p,
           {sup}                        AS superseded_by
    FROM mma_ms.airpax_aggregation_keys k
    WHERE {where}
    GROUP BY k.movement_id, k.booking_movement_id
)
SELECT m.movement_id, m.booking_movement_id, m.has_api, m.has_pnr, m.msgs, m.pax, m.sched_dep,
       m.name_p, m.dob_p, m.doc_p, m.ref_p, m.superseded_by, p.*
FROM m
LEFT JOIN LATERAL (
    SELECT coalesce(bool_or(position({src.sd_needle} in c.movement) > 0), false) AS soft_deleted,
           json_agg(q.kv) FILTER (WHERE q.kv IS NOT NULL) AS kv
    FROM mma_ms.cdc_movement c
    LEFT JOIN LATERAL (SELECT {kv} AS kv) q ON true
    WHERE {RUNLOG_JOIN.format(b='m')}
) p ON true
""".replace('%%', '%')

def target_sql(src, ids):
    return f"""
SELECT t.movement_id, t.booking_movement_id, p.soft_deleted
FROM (SELECT DISTINCT movement_id, booking_movement_id FROM mma_ms.airpax_aggregation_keys
      WHERE movement_id IN ({in_list(ids)})) t
LEFT JOIN LATERAL (
    SELECT coalesce(bool_or(position({src.sd_needle} in c.movement) > 0), false) AS soft_deleted
    FROM mma_ms.cdc_movement c WHERE {RUNLOG_JOIN.format(b='t')}
) p ON true
"""

def identity_sql(src, ids):
    """postdep only: raw identity values for the pair checks. used in memory, never written."""
    return ("SELECT movement_id, full_name, date_of_birth::text AS date_of_birth, document_numbers::text AS document_numbers, "
            "passenger_ref FROM mma_ms.airpax_aggregation_keys WHERE movement_id IN (%s)" % in_list(ids))

def svx_pole_sql(ids):
    forms = []
    for m in ids:
        forms += [m, 'APIDQ:S=' + m, 'PNR:S=' + m]
    return ("SELECT 'svx' AS kind, movement_id, svx_id AS val FROM mma_ms.cdc_movement WHERE data_source IN ('APIDQ', 'PNR') AND movement_id IN (%s) AND svx_id IS NOT NULL "
            "UNION ALL SELECT 'pole', movement_id, pole_id FROM mma_ms.cdc_lookup WHERE movement_id IN (%s)"
            % (in_list(forms), in_list(forms)))

# ---------------------------------------------------------------- measures

ESC = re.compile(r'\\(\\|[0-7]{3})')

def unescape(snip):
    """postgres encode(...,'escape') text back to bytes"""
    out, i = bytearray(), 0
    while i < len(snip):
        ch = snip[i]
        if ch == '\\' and i + 1 < len(snip):
            if snip[i + 1] == '\\':
                out.append(92); i += 2; continue
            if re.match(r'[0-7]{3}', snip[i + 1:i + 4]):
                out.append(int(snip[i + 1:i + 4], 8)); i += 4; continue
        o = ord(ch)
        out.append(o if o < 256 else 63)
        i += 1
    return bytes(out)

def length_prefixed(b):
    """zigzag varint length, then that many bytes; None if it does not fit"""
    n, shift, i = 0, 0, 0
    while i < len(b) and i < 3:
        n |= (b[i] & 0x7F) << shift
        i += 1
        if not b[i - 1] & 0x80:
            break
        shift += 7
    n = (n >> 1) ^ -(n & 1)
    if n <= 0 or i + n > len(b):
        return None
    try:
        return b[i:i + n].decode('ascii')
    except UnicodeDecodeError:
        return None

VALID = {
    'flight':   re.compile(r'^[A-Z0-9]{2,3}\s?[0-9]{1,4}[A-Z]?$'),
    'carrier':  re.compile(r'^[A-Z0-9]{2,3}$'),
    'dep_port': re.compile(r'^([A-Z]{3,5}|Non Std Location)$'),
    'arr_port': re.compile(r'^([A-Z]{3,5}|Non Std Location)$'),
    'arr_dt':   re.compile(r'^\d{4}-\d\d-\d\d[ T]\d\d:\d\d(:\d\d)?$'),
    'arr_date': re.compile(r'^\d{4}-\d\d-\d\d$'),
    'arr_time': re.compile(r'^\d\d:?\d\d$'),
    'event':    re.compile(r'^[A-Z]{2}$'),
}

def decode_fields(kv_json, fields):
    """kv_json: json list (per runlog row) of [key, snippet] pairs. returns allow-listed values only."""
    pairs = []
    try:
        for row in json.loads(kv_json) if kv_json else []:
            pairs += row or []
    except (ValueError, TypeError):
        return {}
    found = defaultdict(list)
    for k, snip in pairs:
        v = length_prefixed(unescape(snip))
        if v is not None:
            found[k].append(v.strip())
    out = {}
    for f, keys in fields.items():
        rx = VALID.get(f)
        for k in keys:
            vals = [v for v in found.get(k, []) if rx is None or rx.match(v)]
            if vals:
                # event: keep every code seen across the movement's messages (e.g. CI+DC); others: most common value
                out[f] = '+'.join(sorted(set(vals))) if f == 'event' else Counter(vals).most_common(1)[0][0]
                break
    return out

def build_movements(rows, fields=None):
    mv = {}
    for r in rows:
        mid = r['movement_id']
        d = decode_fields(r.get('kv'), fields or FIELD_KEYS)
        arr = d.get('arr_dt') or (d['arr_date'] + ' ' + d.get('arr_time', '0000').replace(':', '')[:2] + ':' +
                                  d.get('arr_time', '0000').replace(':', '')[2:] if d.get('arr_date') else None)
        mv[mid] = {
            'mid': mid, 'bid': r['booking_movement_id'],
            'api': truthy(r['has_api']), 'pnr': truthy(r['has_pnr']), 'msgs': int(r['msgs'] or 0),
            'pax': int(float(r['pax'])) if r.get('pax') not in (None, '') else None,
            'sched_dep': parse_ts(r['sched_dep']),
            'name': truthy(r['name_p']), 'dob': truthy(r['dob_p']), 'doc': truthy(r['doc_p']), 'ref': truthy(r['ref_p']),
            'sup': bare(r['superseded_by']) if r.get('superseded_by') else None,
            'sd': truthy(r.get('soft_deleted')),
            'flight': d.get('flight'), 'carrier': d.get('carrier'), 'dep_port': d.get('dep_port'),
            'arr_port': d.get('arr_port'), 'sched_arr': arr, 'mode': None,
            'events': set(filter(None, d.get('event', '').split('+'))),
        }
    return mv

def source_of(m):
    return 'API+PNR' if m['api'] and m['pnr'] else ('PNR' if m['pnr'] else 'API')

def api_event(m):
    """API message types seen on a movement: CI (check-in), DC (departure confirmed), CI+DC, OTHER, NONE; None if no API"""
    if not m['api']:
        return None
    e = m.get('events') or set()
    if 'CI' in e and 'DC' in e:
        return 'CI+DC'
    if 'DC' in e:
        return 'DC'
    if 'CI' in e:
        return 'CI'
    return 'OTHER' if e else 'NONE'

def iata_first(values):
    vals = [v for v in values if v]
    iata = [v for v in vals if len(v) == 3]
    return iata or vals

def common(values):
    vals = [v for v in values if v]
    return Counter(vals).most_common(1)[0][0] if vals else None

def classify_bookings(mv, targets):
    """returns {bid: booking dict}. targets: superseded_by id -> (booking, soft_deleted) for ids outside mv."""
    by_b = defaultdict(list)
    for m in mv.values():
        by_b[m['bid']].append(m)
    out = {}
    for bid, ms in by_b.items():
        live = [m for m in ms if not m['sd']]
        sd = [m for m in ms if m['sd']]
        paxes = [m['pax'] for m in ms if m['pax'] is not None]
        pax = max(paxes) if paxes else None
        src = Counter(source_of(m) for m in live)
        n = len(live)
        if n == 0:
            cls = 'empty'
        elif not pax or pax <= 0:
            cls = 'no_pax'
        else:
            cls = 'perfect' if n == pax else ('under' if n > pax else 'over')
        ut = None
        if cls == 'under':
            if src['API'] and src['PNR']:
                ut = 'API/PNR split'
            elif src['PNR'] > max((pax or 0) - src['API+PNR'], 0):
                ut = 'PNR-PNR'
            else:
                ut = 'API-API'
        into_sd = into_other = 0
        for m in sd:
            t = m['sup']
            if not t:
                continue
            tb, tsd = (mv[t]['bid'], mv[t]['sd']) if t in mv else targets.get(t, (None, False))
            m['into_sd'] = bool(tsd)
            m['into_other'] = bool(tb and tb != bid)
            into_sd += m['into_sd']
            into_other += m['into_other']
        flight = common(norm_flight(m['flight'], m['carrier']) for m in ms)
        carrier = common(m['carrier'] for m in ms) or (flight[:2] if flight else None)
        out[bid] = {
            'bid': bid, 'movements': ms, 'live': live, 'sd': sd, 'pax': pax, 'class': cls, 'under_type': ut,
            'src': src, 'into_sd': into_sd, 'into_other': into_other,
            'sched_dep': min((m['sched_dep'] for m in ms if m['sched_dep']), default=None),
            'flight': flight or 'UNKNOWN', 'carrier': carrier or 'UNKNOWN',
            'dep_port': common(iata_first(m['dep_port'] for m in ms)), 'arr_port': common(iata_first(m['arr_port'] for m in ms)),
            'dep_ports': [m['dep_port'] for m in ms if m['dep_port']],
            'sched_arr': parse_ts(common(m['sched_arr'] for m in ms)), 'mode': common(m['mode'] for m in ms),
        }
    return out

def is_airpax(b):
    if b['carrier'] in EXCLUDE_CARRIERS:
        return False
    if (b['dep_port'] or '') in RAIL_PORTS or (b['arr_port'] or '') in RAIL_PORTS:
        return False
    return True

COUNT_COLS = ['bookings', 'assessable', 'perfect', 'under', 'over', 'no_pax', 'under_api_pnr_split', 'under_pnr_pnr',
              'under_api_api', 'api_only_movements', 'pnr_only_movements', 'merged_movements', 'soft_deleted_movements',
              'merged_into_soft_deleted', 'missing_name', 'missing_dob', 'missing_doc',
              'api_ci_only_movements', 'api_dc_only_movements', 'api_ci_dc_movements', 'api_no_event_movements']
EVENT_COL = {'CI': 'api_ci_only_movements', 'DC': 'api_dc_only_movements', 'CI+DC': 'api_ci_dc_movements',
             'OTHER': 'api_no_event_movements', 'NONE': 'api_no_event_movements'}

def counts(bookings):
    c = Counter()
    for b in bookings:
        c['bookings'] += 1
        c[b['class']] += 1
        if b['class'] in ('perfect', 'under', 'over'):
            c['assessable'] += 1
        if b['under_type']:
            c[{'API/PNR split': 'under_api_pnr_split', 'PNR-PNR': 'under_pnr_pnr', 'API-API': 'under_api_api'}[b['under_type']]] += 1
        c['api_only_movements'] += b['src']['API']
        c['pnr_only_movements'] += b['src']['PNR']
        c['merged_movements'] += b['src']['API+PNR']
        c['soft_deleted_movements'] += len(b['sd'])
        c['merged_into_soft_deleted'] += b['into_sd']
        for m in b['live']:
            c['missing_name'] += not m['name']
            c['missing_dob'] += not m['dob']
            c['missing_doc'] += not m['doc']
            ev = api_event(m)
            if ev:
                c[EVENT_COL[ev]] += 1
    return {k: c[k] for k in COUNT_COLS}

def group_flights(bookings):
    """flight = flight number + scheduled departure. a booking with no readable flight number joins the known flight
    with the same scheduled departure and arrival port (or the only known flight at that time)."""
    known = defaultdict(set)
    for b in bookings.values():
        if b['sched_dep'] and b['flight'] != 'UNKNOWN':
            known[(b['sched_dep'], b['arr_port'])].add(b['flight'])
            known[(b['sched_dep'], None)].add(b['flight'])
    fl = defaultdict(list)
    for b in bookings.values():
        if not b['sched_dep']:
            continue
        if b['flight'] == 'UNKNOWN':
            cand = known.get((b['sched_dep'], b['arr_port'])) or known.get((b['sched_dep'], None)) or set()
            if len(cand) == 1:
                b['flight'] = next(iter(cand))
                if b['carrier'] == 'UNKNOWN':
                    b['carrier'] = b['flight'][:2]
        if not is_airpax(b):
            continue
        fl[(b['flight'], b['sched_dep'])].append(b)
    return fl

def flight_row(run_id, snap, key, bs):
    flight, dep = key
    hrs = round((dep - snap).total_seconds() / 3600.0, 1)
    row = {'run_id': run_id, 'snapshot_utc': ts(snap), 'flight_no': flight, 'carrier': common(b['carrier'] for b in bs) or 'UNKNOWN',
           'dep_port': common(b['dep_port'] for b in bs) or '', 'arr_port': common(b['arr_port'] for b in bs) or '',
           'sched_dep_utc': ts(dep), 'hrs_to_dep': hrs, 'dep_bucket': bucket(hrs)}
    row.update(counts(bs))
    arr = common(b['sched_arr'] for b in bs)
    ctry = common(c for b in bs for c in map(country, b['dep_ports']) if c != 'UNKNOWN') or 'UNKNOWN'
    return row, (ctry, row['carrier'], row['dep_bucket'],
                 bucket(round((arr - snap).total_seconds() / 3600.0, 1), dep=False) if arr else 'UNKNOWN')

# ---------------------------------------------------------------- pairs (postdep)

def norm_name(n):
    return [t for t in re.sub(r'[^A-Z ]', ' ', (n or '').upper()).split() if t]

NAME_ORDER = ['exact', 'token_order', 'subset', 'partial', 'different', 'missing']
def name_match(a, b):
    ta, tb = norm_name(a), norm_name(b)
    if not ta or not tb:
        return 'missing'
    if ta == tb:
        return 'exact'
    if set(ta) == set(tb):
        return 'token_order'
    if set(ta) <= set(tb) or set(tb) <= set(ta):
        return 'subset'
    if set(ta) & set(tb):
        return 'partial'
    return 'different'

def parse_docs(v):
    v = (v or '').strip()
    if v in ('', '{}', '[]', 'NULL'):
        return set()
    if v[0] in '{[':
        v = v[1:-1]
    return {x.strip().strip('"') for x in next(csv.reader([v])) if x.strip().strip('"')}

def find_pairs(live_mv, ident, max_group=50):
    """live_mv: movements on one flight (not soft-deleted). ident: mid -> {names,dobs,docs,refs}."""
    idx_dob, idx_doc = defaultdict(set), defaultdict(set)
    for m in live_mv:
        for d in ident[m['mid']]['dobs']:
            idx_dob[d].add(m['mid'])
        for d in ident[m['mid']]['docs']:
            idx_doc[d].add(m['mid'])
    cand = set()
    for g in list(idx_dob.values()) + list(idx_doc.values()):
        if 1 < len(g) <= max_group:
            g = sorted(g)
            cand.update((g[i], g[j]) for i in range(len(g)) for j in range(i + 1, len(g)))
    by_id = {m['mid']: m for m in live_mv}
    out = []
    for a, b in sorted(cand):
        ia, ib = ident[a], ident[b]
        dob, doc = bool(ia['dobs'] & ib['dobs']), bool(ia['docs'] & ib['docs'])
        nm = 'missing'
        for na in ia['names'] or {''}:
            for nb in ib['names'] or {''}:
                r = name_match(na, nb)
                if NAME_ORDER.index(r) < NAME_ORDER.index(nm):
                    nm = r
        ref = True if ia['refs'] & ib['refs'] else (False if ia['refs'] and ib['refs'] else None)
        out.append({'a': by_id[a], 'b': by_id[b], 'dob': dob, 'doc': doc, 'name': nm, 'ref': ref,
                    'likely': doc or (dob and nm in ('exact', 'token_order', 'subset', 'partial'))})
    return out

# ---------------------------------------------------------------- target (metrics DB)

TABLE_COLS = {
    'run_log': ['run_id', 'run_type', 'flight_no', 'snapshot_utc', 'env', 'window_start_utc', 'window_end_utc',
                'script_version', 'rows_read', 'bookings_read', 'status', 'message', 'started_utc', 'finished_utc'],
    'summary_snapshot': ['run_id', 'snapshot_utc', 'dep_country', 'carrier', 'dep_bucket', 'arr_bucket'] + COUNT_COLS,
    'flight_snapshot': ['run_id', 'snapshot_utc', 'flight_no', 'carrier', 'dep_port', 'arr_port', 'sched_dep_utc',
                        'hrs_to_dep', 'dep_bucket'] + COUNT_COLS,
    'booking_detail': ['run_id', 'snapshot_utc', 'booking_ref_hash', 'flight_no', 'sched_dep_utc', 'hrs_to_dep', 'class',
                       'under_type', 'pax_expected', 'movements_live', 'movements_soft_deleted', 'api_only', 'pnr_only',
                       'merged', 'merged_into_soft_deleted', 'merged_into_other_booking', 'pairs_dob_match',
                       'pairs_doc_match', 'pairs_across_bookings', 'dob_conflict', 'merged_same_dob', 'merged_diff_dob',
                       'merged_same_doc'],
    'movement_detail': ['run_id', 'movement_hash', 'booking_ref_hash', 'flight_no', 'sched_dep_utc', 'source', 'messages',
                        'soft_deleted', 'merged_into_hash', 'merged_into_soft_deleted', 'merged_into_other_booking',
                        'svx_id_count', 'pole_id_count', 'person_pole_hash', 'name_present', 'dob_present', 'doc_present',
                        'passenger_ref_present', 'dob_conflict', 'name_conflict', 'api_event', 'merged_same_dob',
                        'merged_same_doc', 'merged_name_match'],
    'movement_pair': ['run_id', 'flight_no', 'sched_dep_utc', 'movement_a_hash', 'movement_b_hash', 'booking_a_hash',
                      'booking_b_hash', 'scope', 'source_a', 'source_b', 'dob_match', 'doc_match', 'name_match',
                      'passenger_ref_match', 'likely_same_person'],
}
LOAD_ORDER = ['run_log', 'summary_snapshot', 'flight_snapshot', 'booking_detail', 'movement_detail', 'movement_pair']

class Metrics:
    def __init__(self, a):
        self.host = a.metrics_host or os.environ.get('METRICS_HOST')
        self.db = os.environ.get('METRICS_DB', 'mmametricsdb')
        self.user = os.environ.get('METRICS_USER', 'agg_owner')
        self.port = os.environ.get('METRICS_PORT', '5432')
        self.password = os.environ.get('METRICS_PASSWORD')
        if not self.host:
            sys.exit('Set METRICS_HOST (the mmametricsdb endpoint) or pass --metrics-host.')

    def _env(self):
        if self.password is None:
            self.password = getpass.getpass('Password for %s on %s: ' % (self.user, self.db))
        env = dict(os.environ, PGPASSWORD=self.password)
        env.setdefault('PGSSLMODE', 'require')
        return env

    def run(self, sql_text, capture=False):
        with tempfile.NamedTemporaryFile('w', suffix='.sql', delete=False) as f:
            f.write(sql_text)
            path = f.name
        try:
            p = subprocess.run(['psql', '-h', self.host, '-p', str(self.port), '-d', self.db, '-U', self.user, '-X', '-q',
                                '-v', 'ON_ERROR_STOP=1', '-At', '-f', path], env=self._env(),
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        finally:
            os.unlink(path)
        if p.returncode != 0:
            raise RuntimeError('metrics DB: ' + clean(p.stderr))
        return p.stdout

    def already(self, env, run_type, snap=None, flight=None, dep=None):
        if run_type == 'hourly':
            where = "snapshot_utc = '%s'" % snap
        else:
            where = "flight_no = '%s' AND window_start_utc <= '%s' AND window_end_utc >= '%s'" % (flight.replace("'", "''"), dep, dep)
        out = self.run("SELECT count(*) FROM agg_monitor.run_log WHERE env = '%s' AND run_type = '%s' AND status = 'OK' AND %s;"
                       % (env, run_type, where))
        return int(out.strip() or 0) > 0

    def reserve_ids(self, n):
        out = self.run("SELECT nextval('agg_monitor.run_log_run_id_seq') FROM generate_series(1, %d);" % n)
        return [int(x) for x in out.split()]

    def load(self, tables, replace_sql):
        tmp = tempfile.mkdtemp(prefix='aggload_')
        try:
            script = ['BEGIN;']
            script += replace_sql
            for t in LOAD_ORDER:
                rows = tables.get(t) or []
                if not rows:
                    continue
                path = os.path.join(tmp, t + '.csv')
                with open(path, 'w', newline='') as f:
                    w = csv.DictWriter(f, fieldnames=TABLE_COLS[t], extrasaction='ignore')
                    w.writeheader()
                    for r in rows:
                        w.writerow({k: ('' if r.get(k) is None else
                                        ('true' if r.get(k) is True else 'false' if r.get(k) is False else r.get(k)))
                                    for k in TABLE_COLS[t]})
                script.append("\\copy agg_monitor.%s (%s) FROM '%s' WITH (FORMAT csv, HEADER true, NULL '')"
                              % (t, ', '.join(TABLE_COLS[t]), path))
            script.append('COMMIT;')
            self.run('\n'.join(script) + '\n')
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def record_failure(self, env, run_type, flight, snap, start, end, message):
        msg = clean(message, 900).replace("'", "''")
        sql = ("INSERT INTO agg_monitor.run_log (run_type, flight_no, snapshot_utc, env, window_start_utc, window_end_utc, "
               "script_version, status, message, finished_utc) VALUES ('%s', %s, '%s', '%s', '%s', '%s', '%s', 'FAILED', '%s', now());"
               % (run_type, ("'%s'" % flight) if flight else 'NULL', ts(snap), env, ts(start), ts(end), VERSION, msg))
        try:
            self.run(sql)
        except Exception as exc:
            log('could not record the failure in run_log:', clean(exc))

# ---------------------------------------------------------------- runs

def read_movements(src, start, end, fields, slice_hours, booking_ids=None):
    rows, t = [], start
    while t < end:
        t2 = min(t + timedelta(hours=slice_hours), end)
        part = src.query(movement_sql(src, t, t2, fields, booking_ids))
        log('  read %s -> %s: %d movements' % (t.strftime('%d/%m %H:%M'), t2.strftime('%d/%m %H:%M'), len(part)))
        rows += part
        t = t2
    return rows

def resolve_targets(src, mv):
    missing = {m['sup'] for m in mv.values() if m['sd'] and m['sup'] and m['sup'] not in mv}
    out = {}
    for part in chunks(missing, 500):
        for r in src.query(target_sql(src, part)):
            out[r['movement_id']] = (r['booking_movement_id'], truthy(r['soft_deleted']))
    return out

def run_hourly(a, src, metrics, salt_ok):
    snap = (a.snapshot or datetime.now(UTC)).replace(minute=0, second=0, microsecond=0)
    start, end = snap - timedelta(hours=a.back_hours), snap + timedelta(hours=a.ahead_hours)
    log('hourly %s %s, departures %s -> %s' % (a.env, ts(snap), ts(start), ts(end)))
    summary = defaultdict(Counter)
    frows, rows_read, bookings_read = [], 0, 0
    t = start
    while t < end:                                   # slice by departure time: bounded memory
        t2 = min(t + timedelta(hours=a.slice_hours), end)
        rows = src.query(movement_sql(src, t, t2, a.fields))
        rows_read += len(rows)
        mv = build_movements(rows, a.fields)
        bks = classify_bookings(mv, resolve_targets(src, mv))
        bookings_read += len(bks)
        for key, bs in group_flights(bks).items():
            fr, skey = flight_row(None, snap, key, bs)
            frows.append(fr)
            for k in COUNT_COLS:
                summary[skey][k] += fr[k]
        log('  %s -> %s: %d movements, %d bookings, %d flights so far'
            % (t.strftime('%d/%m %H:%M'), t2.strftime('%d/%m %H:%M'), len(mv), len(bks), len(frows)))
        t = t2
    srows = [dict({'snapshot_utc': ts(snap), 'dep_country': k[0], 'carrier': k[1], 'dep_bucket': k[2], 'arr_bucket': k[3]},
                  **{c: v[c] for c in COUNT_COLS}) for k, v in summary.items()]
    tot = Counter()
    for r in srows:
        for c in ('bookings', 'assessable', 'perfect', 'under', 'over', 'no_pax'):
            tot[c] += r[c]
    log('totals: %s' % dict(tot))
    if a.dry_run:
        log('dry run: %d summary rows, %d flight rows - nothing written' % (len(srows), len(frows)))
        return 0
    if not a.replace and metrics.already(a.env, 'hourly', ts(snap)):
        log('an OK hourly run for %s %s is already loaded - skipping (use --replace to redo it)' % (a.env, ts(snap)))
        return 0
    try:
        run_id = metrics.reserve_ids(1)[0]
        for r in srows + frows:
            r['run_id'] = run_id
        rl = {'run_id': run_id, 'run_type': 'hourly', 'flight_no': None, 'snapshot_utc': ts(snap), 'env': a.env,
              'window_start_utc': ts(start), 'window_end_utc': ts(end), 'script_version': VERSION,
              'rows_read': rows_read, 'bookings_read': bookings_read, 'status': 'OK',
              'message': '%d flights' % len(frows), 'started_utc': ts(a.started), 'finished_utc': ts(datetime.now(UTC))}
        replace = []
        if a.replace:
            replace.append("DELETE FROM agg_monitor.run_log WHERE env = '%s' AND run_type = 'hourly' AND snapshot_utc = '%s';"
                           % (a.env, ts(snap)))
        metrics.load({'run_log': [rl], 'summary_snapshot': srows, 'flight_snapshot': frows}, replace)
        log('loaded run %d: %d summary rows, %d flight rows' % (run_id, len(srows), len(frows)))
        return 0
    except Exception as exc:
        log('FAILED:', clean(exc))
        metrics.record_failure(a.env, 'hourly', None, snap, start, end, exc)
        return 1

def run_postdep(a, src, metrics, salt_ok, hasher):
    snap = (a.snapshot or datetime.now(UTC)).replace(second=0, microsecond=0)
    start, end = snap - timedelta(minutes=a.from_mins), snap - timedelta(minutes=a.to_mins)
    log('postdep %s %s, flights departed %s -> %s' % (a.env, ts(snap), ts(start), ts(end)))
    rows = src.query(movement_sql(src, start, end, a.fields))
    mv = build_movements(rows, a.fields)
    bks = classify_bookings(mv, resolve_targets(src, mv))
    flights = group_flights(bks)
    if a.flight:
        want = norm_flight(a.flight)
        flights = {k: v for k, v in flights.items() if k[0] == want}
    log('%d movements, %d bookings, %d airpax flights' % (len(mv), len(bks), len(flights)))
    if not flights:
        log('no flights in this window - nothing to do')
        return 0
    # identity values for pair checks (in memory only) and svx/pole counts, for movements on these flights
    mids = [m['mid'] for bs in flights.values() for b in bs for m in b['movements']]
    targets = [m['sup'] for bs in flights.values() for b in bs for m in b['sd'] if m['sup']]
    ident = defaultdict(lambda: {'names': set(), 'dobs': set(), 'docs': set(), 'refs': set()})
    for part in chunks(sorted(set(mids) | set(targets)), 500):
        for r in src.query(identity_sql(src, part)):
            d = ident[r['movement_id']]
            if (r.get('full_name') or '').strip():
                d['names'].add(r['full_name'].strip())
            if (r.get('date_of_birth') or '').strip():
                d['dobs'].add(r['date_of_birth'].strip())
            d['docs'] |= parse_docs(r.get('document_numbers'))
            if (r.get('passenger_ref') or '').strip():
                d['refs'].add(r['passenger_ref'].strip())
    svx, poles = defaultdict(set), defaultdict(set)
    if not a.skip_svx_pole:
        for part in chunks(mids, 300):
            for r in src.query(svx_pole_sql(part)):
                (svx if r['kind'] == 'svx' else poles)[bare(r['movement_id'])].add(r['val'])
    if a.dry_run:
        c = Counter(b['class'] for bs in flights.values() for b in bs)
        log('dry run: classes %s - nothing written' % dict(c))
        return 0
    if not salt_ok:
        sys.exit('AGG_HASH_SALT is not set (needed to hash POLE ids).')
    H = hasher
    keys = sorted(flights)
    merge_cmp = {}                      # soft-deleted movement -> how it compares with the movement it merged into
    for bs in flights.values():
        for b in bs:
            for m in b['sd']:
                if not m['sup']:
                    continue
                ia, it = ident[m['mid']], ident[m['sup']]
                nm = 'missing'
                for na in ia['names'] or {''}:
                    for nb in it['names'] or {''}:
                        r = name_match(na, nb)
                        if NAME_ORDER.index(r) < NAME_ORDER.index(nm):
                            nm = r
                merge_cmp[m['mid']] = {
                    'same_dob': bool(ia['dobs'] & it['dobs']),
                    'diff_dob': bool(ia['dobs'] and it['dobs'] and not ia['dobs'] & it['dobs']),
                    'same_doc': bool(ia['docs'] & it['docs']), 'name': nm}
    if not a.replace:
        done = [k for k in keys if metrics.already(a.env, 'post_departure', None, k[0], ts(k[1]))]
        if done:
            log('already loaded, skipping: %s (use --replace to redo)' % ', '.join(k[0] for k in done))
        keys = [k for k in keys if k not in done]
        if not keys:
            return 0
    run_ids = metrics.reserve_ids(len(keys))
    T = defaultdict(list)
    replace = []
    for run_id, key in zip(run_ids, keys):
        bs = flights[key]
        flight, dep = key
        hrs = round((dep - snap).total_seconds() / 3600.0, 1)
        live = [m for b in bs for m in b['live']]
        pairs = find_pairs(live, ident)
        dob_conf = {m['mid'] for m in live if len(ident[m['mid']]['dobs']) > 1}
        name_conf = {m['mid'] for m in live if len({' '.join(sorted(norm_name(n))) for n in ident[m['mid']]['names']}) > 1}
        in_pair = {p['a']['bid'] for p in pairs} | {p['b']['bid'] for p in pairs}
        keep = [b for b in bs if b['class'] != 'perfect' or b['bid'] in in_pair or b['into_sd'] or b['into_other']]
        T['run_log'].append({'run_id': run_id, 'run_type': 'post_departure', 'flight_no': flight, 'snapshot_utc': ts(snap),
                             'env': a.env, 'window_start_utc': ts(start), 'window_end_utc': ts(end), 'script_version': VERSION,
                             'rows_read': sum(len(b['movements']) for b in bs), 'bookings_read': len(bs), 'status': 'OK',
                             'message': '%d detail bookings, %d pairs' % (len(keep), len(pairs)),
                             'started_utc': ts(a.started), 'finished_utc': ts(datetime.now(UTC))})
        fr, _ = flight_row(run_id, snap, key, bs)
        T['flight_snapshot'].append(fr)
        if a.replace:
            replace.append("DELETE FROM agg_monitor.run_log WHERE env = '%s' AND run_type = 'post_departure' AND flight_no = '%s' "
                           "AND window_start_utc <= '%s' AND window_end_utc >= '%s';"
                           % (a.env, flight.replace("'", "''"), ts(dep), ts(dep)))
        pstat = defaultdict(Counter)
        for p in pairs:
            within = p['a']['bid'] == p['b']['bid']
            if within:
                pstat[p['a']['bid']]['dob'] += p['dob']
                pstat[p['a']['bid']]['doc'] += p['doc']
            else:
                pstat[p['a']['bid']]['across'] += 1
                pstat[p['b']['bid']]['across'] += 1
        for b in keep:
            bh = b['bid']                       # Cerberus booking movement id (already a system hash)
            mc = [merge_cmp[m['mid']] for m in b['sd'] if m['mid'] in merge_cmp]
            T['booking_detail'].append({
                'run_id': run_id, 'snapshot_utc': ts(snap), 'booking_ref_hash': bh, 'flight_no': flight,
                'sched_dep_utc': ts(dep), 'hrs_to_dep': hrs, 'class': b['class'], 'under_type': b['under_type'],
                'pax_expected': b['pax'], 'movements_live': len(b['live']), 'movements_soft_deleted': len(b['sd']),
                'api_only': b['src']['API'], 'pnr_only': b['src']['PNR'], 'merged': b['src']['API+PNR'],
                'merged_into_soft_deleted': b['into_sd'], 'merged_into_other_booking': b['into_other'],
                'pairs_dob_match': pstat[b['bid']]['dob'],
                'pairs_doc_match': pstat[b['bid']]['doc'], 'pairs_across_bookings': pstat[b['bid']]['across'],
                'dob_conflict': sum(m['mid'] in dob_conf for m in b['live']),
                'merged_same_dob': sum(c['same_dob'] for c in mc), 'merged_diff_dob': sum(c['diff_dob'] for c in mc),
                'merged_same_doc': sum(c['same_doc'] for c in mc)})
            for m in b['movements']:
                pp = sorted(p for p in poles.get(m['mid'], ()) if str(p).startswith('P='))
                T['movement_detail'].append({
                    'run_id': run_id, 'movement_hash': m['mid'], 'booking_ref_hash': bh, 'flight_no': flight,
                    'sched_dep_utc': ts(dep), 'source': source_of(m), 'messages': m['msgs'], 'soft_deleted': m['sd'],
                    'merged_into_hash': m['sup'] if m['sd'] and m['sup'] else None,
                    'merged_into_soft_deleted': bool(m.get('into_sd')), 'merged_into_other_booking': bool(m.get('into_other')),
                    'svx_id_count': len(svx.get(m['mid'], ())), 'pole_id_count': len(poles.get(m['mid'], ())),
                    'person_pole_hash': H(pp[0], 'P') if pp else None,
                    'name_present': m['name'], 'dob_present': m['dob'], 'doc_present': m['doc'], 'passenger_ref_present': m['ref'],
                    'dob_conflict': m['mid'] in dob_conf, 'name_conflict': m['mid'] in name_conf,
                    'api_event': api_event(m),
                    'merged_same_dob': merge_cmp[m['mid']]['same_dob'] if m['mid'] in merge_cmp else None,
                    'merged_same_doc': merge_cmp[m['mid']]['same_doc'] if m['mid'] in merge_cmp else None,
                    'merged_name_match': merge_cmp[m['mid']]['name'] if m['mid'] in merge_cmp else None})
        kept = {b['bid'] for b in keep}
        for p in pairs:
            if p['a']['bid'] not in kept or p['b']['bid'] not in kept:
                continue
            ha, hb = p['a']['mid'], p['b']['mid']
            A, B = (p['a'], p['b']) if ha < hb else (p['b'], p['a'])
            T['movement_pair'].append({
                'run_id': run_id, 'flight_no': flight, 'sched_dep_utc': ts(dep),
                'movement_a_hash': min(ha, hb), 'movement_b_hash': max(ha, hb),
                'booking_a_hash': A['bid'], 'booking_b_hash': B['bid'],
                'scope': 'within_booking' if A['bid'] == B['bid'] else 'across_bookings',
                'source_a': source_of(A), 'source_b': source_of(B), 'dob_match': p['dob'], 'doc_match': p['doc'],
                'name_match': p['name'], 'passenger_ref_match': p['ref'], 'likely_same_person': p['likely']})
    try:
        metrics.load(T, replace)
        log('loaded %d flight runs: %d detail bookings, %d movements, %d pairs'
            % (len(keys), len(T['booking_detail']), len(T['movement_detail']), len(T['movement_pair'])))
        return 0
    except Exception as exc:
        log('FAILED:', clean(exc))
        metrics.record_failure(a.env, 'post_departure', 'BATCH', snap, start, end, exc)
        return 1

def run_retention(a, metrics):
    stmts = [
        ("detail older than %d days" % a.detail_days,
         "DELETE FROM agg_monitor.booking_detail WHERE snapshot_utc < now() - interval '%d days'" % a.detail_days),
        ("hourly flight rows older than %d days" % a.hourly_flight_days,
         "DELETE FROM agg_monitor.flight_snapshot f USING agg_monitor.run_log r WHERE f.run_id = r.run_id "
         "AND r.run_type = 'hourly' AND f.snapshot_utc < now() - interval '%d days'" % a.hourly_flight_days),
        ("runs older than %d days" % a.keep_days,
         "DELETE FROM agg_monitor.run_log WHERE snapshot_utc < now() - interval '%d days'" % a.keep_days),
    ]
    for label, sql in stmts:
        if a.dry_run:
            n = metrics.run('SELECT count(*) FROM (%s) x;' % sql.replace('DELETE FROM', 'SELECT 1 FROM', 1)
                            .replace(' USING ', ' JOIN ').replace(' WHERE f.run_id = r.run_id AND', ' ON f.run_id = r.run_id WHERE'))
            log('would delete %s: %s rows' % (label, n.strip()))
        else:
            out = metrics.run('WITH d AS (%s RETURNING 1) SELECT count(*) FROM d;' % sql)
            log('deleted %s: %s rows' % (label, out.strip()))
    return 0

def run_check(src, metrics):
    missing, mtype = src.setup()
    log('CDC store: cdc_movement.movement is %s' % mtype)
    if missing:
        log('MISSING columns in the CDC store: %s' % ', '.join(missing))
    else:
        log('CDC store: all needed columns found')
    if not src.has_sup:
        log('NOTE: no superseded_by column - merged-into-soft-deleted / other-booking counts will be 0')
    out = metrics.run("SELECT current_user || ' sees ' || count(*) || ' tables: ' || coalesce(string_agg(table_name, ',' ORDER BY table_name), 'none') "
                      "FROM information_schema.tables WHERE table_schema = 'agg_monitor';")
    log('metrics DB: %s' % out.strip())
    return 1 if missing else 0

def mask(v):
    return re.sub(r'[a-z]', 'a', re.sub(r'[A-Z]', 'A', re.sub(r'[0-9]', '9', v)))

def run_inspect(src, a):
    """for a sample of RUNLOG payloads: how often each field is found, and its masked shape. no values."""
    kv = payload_sql(a.fields, src.payload_expr)
    for ds in ('RUNLOGAPIDQ', 'RUNLOGPNR'):
        rows = src.query("SELECT json_build_array({kv}) AS kv, position({sd} in c.movement) > 0 AS sd "
                         "FROM mma_ms.cdc_movement c WHERE c.data_source = '{ds}' AND c.movement IS NOT NULL LIMIT {n}"
                         .format(kv=kv, sd=src.sd_needle, ds=ds, n=a.sample))
        print('\n%s: %d payloads sampled, %d with SOFT-DELETE' % (ds, len(rows), sum(truthy(r['sd']) for r in rows)))
        if not rows:
            continue
        hits, shapes = Counter(), defaultdict(Counter)
        for r in rows:
            d = decode_fields(r['kv'], a.fields)
            for f, v in d.items():
                hits[f] += 1
                shapes[f][mask(v)] += 1
        for f in a.fields:
            top = ', '.join('%s x%d' % (k, n) for k, n in shapes[f].most_common(3))
            print('  %-9s found in %3d%%   %s' % (f, round(100.0 * hits[f] / len(rows)), top))
    print('\nkeys used (override with --field name=key1,key2):')
    for f, ks in a.fields.items():
        print('  %-9s %s' % (f, ', '.join(ks)))
    return 0

# ---------------------------------------------------------------- selftest

def selftest():
    def kvjson(vals):
        def esc(b):
            return ''.join('\\\\' if c == 92 else ('\\%03o' % c if c > 126 else chr(c)) for c in b)
        pairs = []
        for k, v in vals.items():
            vb = v.encode()
            pairs.append([k, esc(bytes([len(vb) * 2]) + vb + b'\x02' + 'commonAPIPlus'.encode())[:24]])
        return json.dumps([pairs, [['flightSummary.flightCode', '\x0cjunk']]])
    def m(mid, bid, api, pnr, pax, sd=False, sup=None, flight='EK0001', dob=True):
        return {'movement_id': mid, 'booking_movement_id': bid, 'has_api': 't' if api else 'f', 'has_pnr': 't' if pnr else 'f',
                'msgs': '1', 'pax': str(pax) if pax is not None else '', 'sched_dep': '2026-12-09 08:00:00+00',
                'name_p': 't', 'dob_p': 't' if dob else 'f', 'doc_p': 't', 'ref_p': 't', 'superseded_by': sup or '',
                'soft_deleted': 't' if sd else 'f',
                'kv': kvjson({'flightSummary.flightCode': flight, 'flightDetails.departureAirport': 'OMDB',
                              'arrival_iataCode': 'LHR', 'flightDetails.arrivalDateTime': '2026-12-09 15:30:00',
                              'flightDetails.flightId': '_JUNKID'})}
    rows = [
        m('m1', 'b1', 1, 1, 1),                                       # perfect, merged
        m('m2', 'b2', 1, 0, 1), m('m3', 'b2', 0, 1, 1),               # API/PNR split
        m('m4', 'b3', 0, 1, 1), m('m5', 'b3', 0, 1, 1),               # PNR-PNR
        m('m6', 'b4', 1, 0, 2),                                       # over (or missing passenger)
        m('m7', 'b5', 1, 0, 0),                                       # no pax
        m('m8', 'b6', 1, 1, 1), m('m9', 'b6', 1, 0, 1, sd=True, sup='m8'),   # normal merge leaves a soft-delete
        m('m10', 'b7', 1, 0, 1, sd=True, sup='m9'),                   # merged into soft-deleted + other booking -> empty
        m('m11', 'b8', 1, 0, 1, flight='9F0123'),                     # rail carrier -> excluded
    ]
    mv = build_movements(rows)
    bks = classify_bookings(mv, {})
    got = {b: (x['class'], x['under_type']) for b, x in bks.items()}
    assert got['b1'] == ('perfect', None) and got['b2'] == ('under', 'API/PNR split'), got
    assert got['b3'] == ('under', 'PNR-PNR') and got['b4'] == ('over', None) and got['b5'] == ('no_pax', None), got
    assert got['b6'] == ('perfect', None) and bks['b6']['into_sd'] == 0 and bks['b6']['into_other'] == 0
    assert got['b7'] == ('empty', None) and bks['b7']['into_sd'] == 1 and bks['b7']['into_other'] == 1
    fl = group_flights(bks)
    assert list(fl) == [('EK0001', parse_ts('2026-12-09 08:00:00+00'))], fl.keys()
    fr, skey = flight_row(1, parse_ts('2026-12-09 07:00:00+00'), list(fl)[0], list(fl.values())[0])
    assert fr['bookings'] == 7 and fr['assessable'] == 5 and fr['perfect'] + fr['under'] + fr['over'] == fr['assessable']
    assert fr['soft_deleted_movements'] == 2 and fr['merged_into_soft_deleted'] == 1 and fr['dep_bucket'] == '08 0-2h'
    assert skey == ('AE', 'EK', '08 0-2h', '05 6-12h'), skey
    assert fr['dep_port'] == 'OMDB' and fr['arr_port'] == 'LHR', fr
    b9 = dict(bks['b1'], bid='b9', flight='UNKNOWN', carrier='UNKNOWN')
    assert list(group_flights({'b1': bks['b1'], 'b9': b9})) == [('EK0001', bks['b1']['sched_dep'])] and b9['carrier'] == 'EK'
    assert length_prefixed(unescape('\\014AB1234xyz')) == 'AB1234' and length_prefixed(b'\x40AB') is None
    assert decode_fields(json.dumps([[['flightDetails.flightId', '\x10_ABCDEFG..']]]), FIELD_KEYS) == {}
    ident = defaultdict(lambda: {'names': set(), 'dobs': set(), 'docs': set(), 'refs': set()})
    ident['m2'] = {'names': {'JUDE LARKIN'}, 'dobs': {'1990-02-02'}, 'docs': {'P2'}, 'refs': set()}
    ident['m3'] = {'names': {'LARKIN JUDE'}, 'dobs': {'1990-02-02'}, 'docs': set(), 'refs': set()}
    pairs = find_pairs([mv['m2'], mv['m3']], ident)
    assert len(pairs) == 1 and pairs[0]['name'] == 'token_order' and pairs[0]['likely'], pairs
    mv2 = build_movements([dict(m('e1', 'b9', 1, 0, 1), kv=json.dumps([[['flightDetails.eventCode', '\x04CI'], ['flightDetails.eventCode', '\x04DC']]]))])
    assert mv2['e1']['events'] == {'CI', 'DC'} and api_event(mv2['e1']) == 'CI+DC', mv2['e1']['events']
    assert api_event(dict(mv['m3'])) is None and api_event(dict(mv['m2'], events=set())) == 'NONE'
    assert fr['api_no_event_movements'] == fr['api_only_movements'] + fr['merged_movements'] - fr['api_ci_only_movements'] - fr['api_dc_only_movements'] - fr['api_ci_dc_movements']
    H = Hasher('s')
    assert H('b1', 'B') == H('b1', 'B') != Hasher('t')('b1', 'B') and H('b1', 'B').startswith('B')
    assert norm_flight('EK001') == 'EK0001' and bucket(-3) == '10 Dep 2h+ ago' and country('gblhr') == 'GB'
    sql = movement_sql(type('S', (), {'payload_expr': "encode(c.movement, 'escape')", 'doc_is_array': True,
                                      'sd_needle': "convert_to('SOFT-DELETE', 'UTF8')", 'sup_col': 'superceded_by'})(),
                       parse_ts('2026-12-09 00:00:00+00'), parse_ts('2026-12-09 06:00:00+00'), FIELD_KEYS)
    assert 'full_name, \'\') <> \'\'' in sql and 'SOFT-DELETE' in sql and 'superceded_by' in sql and 'RUNLOGPNR' in sql
    print('selftest OK')
    return 0

# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('mode', choices=['check', 'inspect', 'hourly', 'postdep', 'retention', 'selftest'])
    ap.add_argument('--env', default=os.environ.get('AGG_ENV', 'SIT'), choices=['DEV', 'SIT', 'NFT', 'BEVAL', 'PREPROD', 'PROD'])
    ap.add_argument('--snapshot', help='"as at" time, UTC, e.g. 2026-12-09T10:00 (default now)')
    ap.add_argument('--dry-run', action='store_true', help='read and compute, write nothing')
    ap.add_argument('--replace', action='store_true', help='delete an earlier run for the same snapshot/flight first')
    ap.add_argument('--back-hours', type=float, default=2)
    ap.add_argument('--ahead-hours', type=float, default=72)
    ap.add_argument('--slice-hours', type=float, default=6)
    ap.add_argument('--from-mins', type=int, default=25, help='postdep: departed at most this many mins ago')
    ap.add_argument('--to-mins', type=int, default=10, help='postdep: departed at least this many mins ago')
    ap.add_argument('--flight', help='postdep: only this flight, e.g. EK0001')
    ap.add_argument('--skip-svx-pole', action='store_true')
    ap.add_argument('--field', action='append', default=[], help='payload keys, e.g. flight=flightCode,flightNumber')
    ap.add_argument('--keep-days', type=int, default=395)
    ap.add_argument('--detail-days', type=int, default=90)
    ap.add_argument('--hourly-flight-days', type=int, default=30)
    ap.add_argument('--metrics-host')
    ap.add_argument('--sample', type=int, default=200, help='inspect: payloads per source')
    a = ap.parse_args()
    a.started = datetime.now(UTC)
    a.snapshot = parse_ts(a.snapshot) if a.snapshot else None
    a.fields = {k: list(v) for k, v in FIELD_KEYS.items()}
    for f in a.field:
        k, _, v = f.partition('=')
        if k not in a.fields or not v:
            sys.exit('--field must be one of %s, e.g. flight=flightCode' % ', '.join(a.fields))
        a.fields[k] = [x.strip() for x in v.split(',') if x.strip()]
    if a.mode == 'selftest':
        return selftest()
    salt = os.environ.get('AGG_HASH_SALT')
    metrics = None if a.mode == 'inspect' or (a.dry_run and a.mode != 'retention') else Metrics(a)
    if a.mode == 'retention':
        return run_retention(a, metrics)
    src = Source(os.environ.get('PSQL_CMD', 'cdc-db'))
    if a.mode == 'check':
        return run_check(src, metrics or Metrics(a))
    missing, _ = src.setup()
    if missing:
        sys.exit('CDC store is missing columns this script needs: %s (run: check)' % ', '.join(missing))
    if a.mode == 'inspect':
        return run_inspect(src, a)
    if a.mode == 'hourly':
        return run_hourly(a, src, metrics, bool(salt))
    return run_postdep(a, src, metrics, bool(salt), Hasher(salt))

if __name__ == '__main__':
    try:
        sys.exit(main())
    except RuntimeError as exc:
        log('ERROR:', clean(exc, 600))
        sys.exit(2)
    except KeyboardInterrupt:
        sys.exit(130)
