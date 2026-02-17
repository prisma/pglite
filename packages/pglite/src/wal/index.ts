import { serialize } from '@electric-sql/pg-protocol'
import type { Extension, PGliteInterface, Results } from '../interface.js'
import { parseResults } from '../parse.js'
import { parsers } from '../types.js'

export type WalEvent =
  | {
      type: 'begin'
      lsn: string
      xid: number
      commitTimeMicros: bigint
      finalLsn: string
    }
  | {
      type: 'commit'
      lsn: string
      endLsn: string
      commitTimeMicros: bigint
    }
  | {
      type: 'relation'
      relId: number
      schema: string
      table: string
      replicaIdentity: number
      columns: RelationColumn[]
    }
  | {
      type: 'insert'
      relId: number
      new: Record<string, string | null>
    }
  | {
      type: 'update'
      relId: number
      old?: Record<string, string | null>
      key?: Record<string, string | null>
      new?: Record<string, string | null>
    }
  | {
      type: 'delete'
      relId: number
      old?: Record<string, string | null>
      key?: Record<string, string | null>
    }

export type RelationColumn = {
  flags: number
  name: string
  typeOid: number
  typeMod: number
}

type RelationCache = Map<
  number,
  {
    schema: string
    table: string
    columns: RelationColumn[]
  }
>

type WalEnsureOpts = {
  slot: string
  publication: string
  tables?: Array<{ schema?: string; table: string }>
}

type WalPollOpts = {
  slot: string
  publication: string
  maxChanges?: number
  protoVersion?: 1 | 2
}

export type WalNamespace = {
  ensure(opts: WalEnsureOpts): Promise<void>
  poll(opts: WalPollOpts): Promise<WalEvent[]>
}

const TEXT_DECODER = new TextDecoder()

export function wal(): Extension {
  return {
    name: 'WAL',
    setup: async (pg: PGliteInterface) => {
      const relCacheBySlot = new Map<string, RelationCache>()

      const namespaceObj: WalNamespace = {
      ensure: async ({ slot, publication, tables }) => {
        const walLevel = (await pg.query<{ wal_level: string }>('SHOW wal_level'))
          .rows[0]?.wal_level
        if (walLevel !== 'logical') {
          throw new Error(
            `wal_level must be set to logical. Current value: ${walLevel ?? '<unknown>'}. ` +
              'Set postgresConfig.wal_level = "logical" when creating PGlite.',
          )
        }

        const publicationExists = (
          await pg.query<{ exists: boolean }>(
            'SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1) AS exists',
            [publication],
          )
        ).rows[0]?.exists

        if (!publicationExists) {
          if (tables && tables.length === 0) {
            throw new Error('tables must be omitted or contain at least one table')
          }

          if (tables?.length) {
            const tableList = tables
              .map((t) => `${quoteIdent(t.schema ?? 'public')}.${quoteIdent(t.table)}`)
              .join(', ')
            await pg.exec(
              `CREATE PUBLICATION ${quoteIdent(publication)} FOR TABLE ${tableList}`,
            )
          } else {
            await pg.exec(
              `CREATE PUBLICATION ${quoteIdent(publication)} FOR ALL TABLES`,
            )
          }
        }

        const existingSlot = await pg.query<{ plugin: string | null }>(
          'SELECT plugin FROM pg_replication_slots WHERE slot_name = $1',
          [slot],
        )

        if (existingSlot.rows.length === 0) {
          await pg.query(
            'SELECT * FROM pg_create_logical_replication_slot($1, $2)',
            [slot, 'pgoutput'],
          )
        } else if (existingSlot.rows[0].plugin !== 'pgoutput') {
          throw new Error(
            `Replication slot ${slot} already exists with plugin ${existingSlot.rows[0].plugin}, expected pgoutput`,
          )
        }
      },

      poll: async ({
        slot,
        publication,
        maxChanges = 1000,
        protoVersion = 1,
      }) => {
        if (!Number.isInteger(maxChanges) || maxChanges <= 0) {
          throw new Error('maxChanges must be a positive integer')
        }

        const sql = `
SELECT lsn::text, xid::text AS xid, data
FROM pg_logical_slot_get_binary_changes(
  ${literal(slot)},
  NULL,
  ${literal(maxChanges)},
  'proto_version', ${literal(String(protoVersion))},
  'publication_names', ${literal(publication)}
)
        `.trim()

        const { messages } = await pg.execProtocol(serialize.query(sql), {
          syncToFs: false,
        })

        const rows = parseResults(messages, parsers)[0]
          ?.rows as Results<{ lsn: string; xid: string; data: Uint8Array | string }>['rows']

        if (!rows?.length) {
          return []
        }

        const relCache = relCacheBySlot.get(slot) ?? new Map()
        relCacheBySlot.set(slot, relCache)

        const out: WalEvent[] = []
        for (const row of rows) {
          const xid = Number(row.xid)
          const data = normalizeData(row.data)
          const events = decodePgOutput(data, relCache)
          for (const event of events) {
            if (event.type === 'begin') {
              out.push({ ...event, xid: Number.isNaN(xid) ? event.xid : xid })
            } else {
              out.push(event)
            }
          }
        }
        return out
      },
    }

    return {
      namespaceObj,
    }
    },
  }
}

export function decodePgOutput(data: Uint8Array, relCache: RelationCache): WalEvent[] {
  const r = new Reader(data)
  const events: WalEvent[] = []

  while (!r.eof()) {
    const tag = r.u8()

    switch (tag) {
      case 0x42: {
        const finalLsn = r.u64()
        const commitTime = r.i64()
        const xid = r.u32()
        events.push({
          type: 'begin',
          lsn: lsnToString(finalLsn),
          finalLsn: lsnToString(finalLsn),
          commitTimeMicros: commitTime,
          xid,
        })
        break
      }

      case 0x43: {
        r.u8() // flags
        const lsn = r.u64()
        const endLsn = r.u64()
        const commitTime = r.i64()
        events.push({
          type: 'commit',
          lsn: lsnToString(lsn),
          endLsn: lsnToString(endLsn),
          commitTimeMicros: commitTime,
        })
        break
      }

      case 0x52: {
        const relId = r.u32()
        const namespace = r.cstring() || 'pg_catalog'
        const relname = r.cstring()
        const replicaIdentity = r.u8()
        const ncols = r.u16()
        const columns: RelationColumn[] = []

        for (let i = 0; i < ncols; i++) {
          const flags = r.u8()
          const name = r.cstring()
          const typeOid = r.u32()
          const typeMod = r.i32()
          columns.push({ flags, name, typeOid, typeMod })
        }

        relCache.set(relId, {
          schema: namespace,
          table: relname,
          columns,
        })

        events.push({
          type: 'relation',
          relId,
          schema: namespace,
          table: relname,
          replicaIdentity,
          columns,
        })
        break
      }

      case 0x49: {
        const relId = r.u32()
        const tupleTag = r.u8()
        if (tupleTag !== 0x4e) {
          throw new Error(
            `pgoutput insert expected 'N' tuple tag, got 0x${tupleTag.toString(16)}`,
          )
        }
        const newRow = readTuple(r, relCache, relId)
        events.push({ type: 'insert', relId, new: newRow })
        break
      }

      case 0x55: {
        const relId = r.u32()
        let key: Record<string, string | null> | undefined
        let old: Record<string, string | null> | undefined
        let neu: Record<string, string | null> | undefined

        while (true) {
          const part = r.u8()
          if (part === 0x4b) {
            key = readTuple(r, relCache, relId)
            continue
          }
          if (part === 0x4f) {
            old = readTuple(r, relCache, relId)
            continue
          }
          if (part === 0x4e) {
            neu = readTuple(r, relCache, relId)
            break
          }
          throw new Error(
            `pgoutput update unexpected part tag 0x${part.toString(16)}`,
          )
        }

        events.push({ type: 'update', relId, key, old, new: neu })
        break
      }

      case 0x44: {
        const relId = r.u32()
        const part = r.u8()
        if (part !== 0x4b && part !== 0x4f) {
          throw new Error(
            `pgoutput delete expected 'K' or 'O', got 0x${part.toString(16)}`,
          )
        }
        const tup = readTuple(r, relCache, relId)
        events.push(
          part === 0x4b
            ? { type: 'delete', relId, key: tup }
            : { type: 'delete', relId, old: tup },
        )
        break
      }

      default:
        throw new Error(`Unsupported pgoutput message tag: 0x${tag.toString(16)}`)
    }
  }

  return events
}

function readTuple(
  r: Reader,
  relCache: RelationCache,
  relId: number,
): Record<string, string | null> {
  const rel = relCache.get(relId)
  if (!rel) {
    throw new Error(`Relation ${relId} not in cache (missing Relation message?)`)
  }

  const ncols = r.u16()
  const tupleColumns = resolveTupleColumns(rel.columns, ncols)
  const out: Record<string, string | null> = {}

  for (let i = 0; i < ncols; i++) {
    const kind = r.u8()
    const colName = tupleColumns[i]?.name ?? `col${i + 1}`

    if (kind === 0x6e) {
      out[colName] = null
      continue
    }

    if (kind === 0x75) {
      continue // unchanged toast, omitted
    }

    if (kind === 0x74) {
      const len = r.i32()
      if (len < 0) {
        throw new Error(`Invalid tuple text length: ${len}`)
      }
      const bytes = r.bytes(len)
      out[colName] = TEXT_DECODER.decode(bytes)
      continue
    }

    throw new Error(`Unknown tuple data kind: 0x${kind.toString(16)}`)
  }

  return out
}

function resolveTupleColumns(
  columns: RelationColumn[],
  ncols: number,
): RelationColumn[] {
  if (ncols === columns.length) {
    return columns
  }

  const keyColumns = columns.filter((column) => (column.flags & 1) === 1)
  if (keyColumns.length === ncols) {
    return keyColumns
  }

  return columns.slice(0, ncols)
}

class Reader {
  private o = 0
  private readonly view: DataView

  constructor(private readonly b: Uint8Array) {
    this.view = new DataView(b.buffer, b.byteOffset, b.byteLength)
  }

  eof() {
    return this.o >= this.b.length
  }

  private ensure(n: number) {
    if (this.o + n > this.b.length) {
      throw new Error(
        `Unexpected end of pgoutput message at offset ${this.o} (need ${n} bytes)`,
      )
    }
  }

  u8() {
    this.ensure(1)
    const v = this.view.getUint8(this.o)
    this.o += 1
    return v
  }

  u16() {
    this.ensure(2)
    const v = this.view.getUint16(this.o, false)
    this.o += 2
    return v
  }

  i32() {
    this.ensure(4)
    const v = this.view.getInt32(this.o, false)
    this.o += 4
    return v
  }

  u32() {
    this.ensure(4)
    const v = this.view.getUint32(this.o, false)
    this.o += 4
    return v
  }

  i64() {
    this.ensure(8)
    const hi = BigInt(this.view.getUint32(this.o, false))
    const lo = BigInt(this.view.getUint32(this.o + 4, false))
    this.o += 8
    const value = (hi << 32n) | lo
    return value & (1n << 63n) ? value - (1n << 64n) : value
  }

  u64() {
    this.ensure(8)
    const hi = BigInt(this.view.getUint32(this.o, false))
    const lo = BigInt(this.view.getUint32(this.o + 4, false))
    this.o += 8
    return (hi << 32n) | lo
  }

  bytes(n: number) {
    this.ensure(n)
    const out = this.b.slice(this.o, this.o + n)
    this.o += n
    return out
  }

  cstring() {
    const start = this.o
    while (this.o < this.b.length && this.b[this.o] !== 0) {
      this.o++
    }

    if (this.o >= this.b.length) {
      throw new Error('Unterminated C string in pgoutput message')
    }

    const out = TEXT_DECODER.decode(this.b.slice(start, this.o))
    this.o++
    return out
  }
}

export function lsnToString(lsn: bigint): string {
  const hi = Number((lsn >> 32n) & 0xffffffffn)
  const lo = Number(lsn & 0xffffffffn)
  return `${hi.toString(16).toUpperCase()}/${lo.toString(16).toUpperCase()}`
}

function normalizeData(data: Uint8Array | string): Uint8Array {
  if (data instanceof Uint8Array) {
    return data
  }

  if (typeof data !== 'string') {
    throw new Error(`Unexpected pgoutput data type: ${typeof data}`)
  }

  if (!data.startsWith('\\x')) {
    throw new Error('Expected bytea in hex format (\\x...)')
  }

  const hex = data.slice(2)
  if (hex.length % 2 !== 0) {
    throw new Error('Invalid bytea hex payload length')
  }

  const out = new Uint8Array(hex.length / 2)
  for (let i = 0; i < out.length; i++) {
    const n = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16)
    if (Number.isNaN(n)) {
      throw new Error(`Invalid bytea hex payload at index ${i}`)
    }
    out[i] = n
  }
  return out
}

function escapeSqlIdent(ident: string): string {
  return ident.replace(/"/g, '""')
}

function quoteIdent(ident: string): string {
  return `"${escapeSqlIdent(ident)}"`
}

function literal(v: string | number): string {
  if (typeof v === 'number') {
    return String(v)
  }
  return `'${String(v).replace(/'/g, "''")}'`
}

export const __walTestUtils = {
  decodePgOutput,
  lsnToString,
}
