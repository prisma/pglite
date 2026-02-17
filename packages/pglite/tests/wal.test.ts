import { describe, it, expect } from 'vitest'
import { wal, decodePgOutput } from '../src/wal/index.js'

function u16(v: number): number[] {
  return [(v >>> 8) & 0xff, v & 0xff]
}

function u32(v: number): number[] {
  return [(v >>> 24) & 0xff, (v >>> 16) & 0xff, (v >>> 8) & 0xff, v & 0xff]
}

function i32(v: number): number[] {
  return u32(v >>> 0)
}

function cstring(text: string): number[] {
  return [...new TextEncoder().encode(text), 0]
}

function textTuple(values: Array<string | null | undefined>): number[] {
  const bytes = [...u16(values.length)]

  for (const value of values) {
    if (value === null) {
      bytes.push(0x6e) // n
      continue
    }

    if (value === undefined) {
      bytes.push(0x75) // u
      continue
    }

    const encoded = [...new TextEncoder().encode(value)]
    bytes.push(0x74, ...i32(encoded.length), ...encoded) // t
  }

  return bytes
}

const integrationDescribe = describe

integrationDescribe('wal extension', () => {
  async function createDb() {
    const { PGlite } = await import('../dist/index.js')
    return await PGlite.create({
      dataDir: 'memory://',
      postgresConfig: {
        wal_level: 'logical',
        max_replication_slots: 5,
        max_wal_senders: 5,
      },
      extensions: { wal: wal() },
    })
  }

  it('fails ensure when wal_level is not logical', async () => {
    const { PGlite } = await import('../dist/index.js')
    const db = await PGlite.create({
      dataDir: 'memory://',
      extensions: { wal: wal() },
    })

    try {
      await expect(
        db.wal.ensure({ slot: 'no_logical_slot', publication: 'no_logical_pub' }),
      ).rejects.toThrow('wal_level must be set to logical')
    } finally {
      await db.close()
    }
  })

  it('passes postgresConfig startup settings for logical decoding', async () => {
    const db = await createDb()

    try {
      const walLevel = await db.query<{ wal_level: string }>('SHOW wal_level')
      const maxReplicationSlots = await db.query<{ max_replication_slots: string }>(
        'SHOW max_replication_slots',
      )
      const maxWalSenders = await db.query<{ max_wal_senders: string }>(
        'SHOW max_wal_senders',
      )

      expect(walLevel.rows[0].wal_level).toBe('logical')
      expect(maxReplicationSlots.rows[0].max_replication_slots).toBe('5')
      expect(maxWalSenders.rows[0].max_wal_senders).toBe('5')
    } finally {
      await db.close()
    }
  })

  it('ensures slot/publication and decodes insert/update/delete changes', async () => {
    const db = await createDb()

    try {
      await db.exec('CREATE TABLE items(id serial primary key, name text, qty int)')

      await db.wal.ensure({ slot: 'ppg_slot', publication: 'ppg_pub' })
      await db.wal.ensure({ slot: 'ppg_slot', publication: 'ppg_pub' }) // idempotent

      const slotExists = await db.query<{ exists: boolean }>(
        "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = 'ppg_slot') AS exists",
      )
      const publicationExists = await db.query<{ exists: boolean }>(
        "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = 'ppg_pub') AS exists",
      )

      expect(slotExists.rows[0].exists).toBe(true)
      expect(publicationExists.rows[0].exists).toBe(true)

      let events = await db.wal.poll({ slot: 'ppg_slot', publication: 'ppg_pub' })
      expect(events).toHaveLength(0)

      await db.exec("INSERT INTO items(name, qty) VALUES ('apple', 1)")
      events = await db.wal.poll({ slot: 'ppg_slot', publication: 'ppg_pub' })
      expect(events.some((e) => e.type === 'relation' && e.table === 'items')).toBe(true)
      expect(
        events.some(
          (e) => e.type === 'insert' && e.new.name === 'apple' && e.new.qty === '1',
        ),
      ).toBe(true)
      expect(events.some((e) => e.type === 'begin')).toBe(true)
      expect(events.some((e) => e.type === 'commit')).toBe(true)

      await db.exec("UPDATE items SET qty = 2 WHERE name = 'apple'")
      events = await db.wal.poll({ slot: 'ppg_slot', publication: 'ppg_pub' })
      expect(events.some((e) => e.type === 'update' && e.new?.qty === '2')).toBe(true)

      await db.exec("DELETE FROM items WHERE name = 'apple'")
      events = await db.wal.poll({ slot: 'ppg_slot', publication: 'ppg_pub' })
      expect(events.some((e) => e.type === 'delete')).toBe(true)
    } finally {
      await db.close()
    }
  })

  it('throws when publication table list is empty', async () => {
    const db = await createDb()

    try {
      await expect(
        db.wal.ensure({
          slot: 'empty_tables_slot',
          publication: 'empty_tables_pub',
          tables: [],
        }),
      ).rejects.toThrow('tables must be omitted or contain at least one table')
    } finally {
      await db.close()
    }
  })

  it('throws if slot already exists with a non-pgoutput plugin', async () => {
    const db = await createDb()

    try {
      await db.exec('CREATE TABLE slot_guard(id int primary key)')
      await db.query('SELECT * FROM pg_create_physical_replication_slot($1)', [
        'slot_guard_slot',
      ])

      await expect(
        db.wal.ensure({ slot: 'slot_guard_slot', publication: 'slot_guard_pub' }),
      ).rejects.toThrow('expected pgoutput')
    } finally {
      await db.close()
    }
  })

  it('validates maxChanges before polling', async () => {
    const db = await createDb()

    try {
      await db.exec('CREATE TABLE max_changes_guard(id int primary key)')
      await db.wal.ensure({
        slot: 'max_changes_slot',
        publication: 'max_changes_pub',
      })

      await expect(
        db.wal.poll({
          slot: 'max_changes_slot',
          publication: 'max_changes_pub',
          maxChanges: 0,
        }),
      ).rejects.toThrow('maxChanges must be a positive integer')

      await expect(
        db.wal.poll({
          slot: 'max_changes_slot',
          publication: 'max_changes_pub',
          maxChanges: -1,
        }),
      ).rejects.toThrow('maxChanges must be a positive integer')

      await expect(
        db.wal.poll({
          slot: 'max_changes_slot',
          publication: 'max_changes_pub',
          maxChanges: 1.5 as number,
        }),
      ).rejects.toThrow('maxChanges must be a positive integer')
    } finally {
      await db.close()
    }
  })

  it('can restrict publication to specific tables', async () => {
    const db = await createDb()

    try {
      await db.exec('CREATE TABLE tracked(id int primary key, value text)')
      await db.exec('CREATE TABLE ignored(id int primary key, value text)')

      await db.wal.ensure({
        slot: 'table_slot',
        publication: 'table_pub',
        tables: [{ table: 'tracked' }],
      })

      await db.exec("INSERT INTO tracked(id, value) VALUES (1, 'yes')")
      await db.exec("INSERT INTO ignored(id, value) VALUES (1, 'no')")

      const events = await db.wal.poll({
        slot: 'table_slot',
        publication: 'table_pub',
      })

      expect(
        events.some((e) => e.type === 'insert' && e.new.value === 'yes'),
      ).toBe(true)
      expect(
        events.some((e) => e.type === 'relation' && e.table === 'ignored'),
      ).toBe(false)
      expect(events.some((e) => e.type === 'insert' && e.new.value === 'no')).toBe(
        false,
      )
    } finally {
      await db.close()
    }
  })
})

describe('wal decoder', () => {
  it('decodes relation + insert messages', () => {
    const relId = 42
    const bytes = new Uint8Array([
      0x52,
      ...u32(relId),
      ...cstring('public'),
      ...cstring('items'),
      0x64,
      ...u16(2),
      0x01,
      ...cstring('id'),
      ...u32(23),
      ...i32(-1),
      0x00,
      ...cstring('name'),
      ...u32(25),
      ...i32(-1),
      0x49,
      ...u32(relId),
      0x4e,
      ...textTuple(['1', 'apple']),
    ])

    const events = decodePgOutput(bytes, new Map())

    expect(events[0]).toMatchObject({
      type: 'relation',
      relId,
      schema: 'public',
      table: 'items',
    })
    expect(events[1]).toEqual({
      type: 'insert',
      relId,
      new: { id: '1', name: 'apple' },
    })
  })

  it('maps key tuples to replica identity columns', () => {
    const relId = 9
    const bytes = new Uint8Array([
      0x52,
      ...u32(relId),
      ...cstring('public'),
      ...cstring('users'),
      0x64,
      ...u16(2),
      0x00,
      ...cstring('name'),
      ...u32(25),
      ...i32(-1),
      0x01,
      ...cstring('id'),
      ...u32(23),
      ...i32(-1),
      0x55,
      ...u32(relId),
      0x4b,
      ...textTuple(['7']),
      0x4e,
      ...textTuple(['alice', '7']),
    ])

    const events = decodePgOutput(bytes, new Map())
    expect(events).toEqual([
      {
        type: 'relation',
        relId,
        schema: 'public',
        table: 'users',
        replicaIdentity: 0x64,
        columns: [
          { flags: 0, name: 'name', typeOid: 25, typeMod: -1 },
          { flags: 1, name: 'id', typeOid: 23, typeMod: -1 },
        ],
      },
      {
        type: 'update',
        relId,
        key: { id: '7' },
        old: undefined,
        new: { name: 'alice', id: '7' },
      },
    ])
  })

  it('throws on unsupported message tags', () => {
    expect(() => decodePgOutput(new Uint8Array([0x58]), new Map())).toThrow(
      'Unsupported pgoutput message tag',
    )
  })

  it('throws when tuple relation metadata is missing', () => {
    const relId = 11
    const insertOnly = new Uint8Array([
      0x49,
      ...u32(relId),
      0x4e,
      ...textTuple(['1']),
    ])

    expect(() => decodePgOutput(insertOnly, new Map())).toThrow(
      `Relation ${relId} not in cache`,
    )
  })

  it('omits unchanged toast columns and keeps null columns', () => {
    const relId = 15
    const bytes = new Uint8Array([
      0x52,
      ...u32(relId),
      ...cstring('public'),
      ...cstring('docs'),
      0x64,
      ...u16(3),
      0x00,
      ...cstring('id'),
      ...u32(23),
      ...i32(-1),
      0x00,
      ...cstring('content'),
      ...u32(25),
      ...i32(-1),
      0x00,
      ...cstring('metadata'),
      ...u32(25),
      ...i32(-1),
      0x55,
      ...u32(relId),
      0x4e,
      ...textTuple(['1', undefined, null]),
    ])

    const events = decodePgOutput(bytes, new Map())

    expect(events).toEqual([
      {
        type: 'relation',
        relId,
        schema: 'public',
        table: 'docs',
        replicaIdentity: 0x64,
        columns: [
          { flags: 0, name: 'id', typeOid: 23, typeMod: -1 },
          { flags: 0, name: 'content', typeOid: 25, typeMod: -1 },
          { flags: 0, name: 'metadata', typeOid: 25, typeMod: -1 },
        ],
      },
      {
        type: 'update',
        relId,
        key: undefined,
        old: undefined,
        new: { id: '1', metadata: null },
      },
    ])
  })
})
