import { Dexie, type Table, type Collection } from "dexie";
import { versionedIndexedDB } from './indexeddb-version.js';
import { assertReplicaSequence, readReplicaSequence } from './indexeddb-sequence.js';
import { entityRecord, indexedDBReadView, type EntityRecord, type ReadCoverage } from './indexeddb-read-view.js';
import type { ReducerReadView } from '@gonvex/local-runtime/portable';
import {mergeReplicaRecord} from './replica-record.js';
import type {ReplicaCursor} from '@gonvex/protocol';
import type {
  LocalReplicaStorage,
  ReplicaScope,
  ReplicaSnapshot,
  ReplicaTransaction,
  ReplicaWindow,
  ReplicaRow,
  ReplicaStorageChanges,
  ReplicaMetadataCommit,
  ReplicaStorageCommit,
  ReplicaWindowWriteContext,
} from "./local-replica.js";

type WindowRecord = { scope: ReplicaScope; signature: string; value: string; sequence?:number; deleted?:boolean };
type WindowCursorEntry = { cursor?: ReplicaCursor; sequence: number };
type WindowCursorMap = Record<string, WindowCursorEntry>;
type MetaRecord = { scope: ReplicaScope; key: string; value: string };
type LegacySnapshotRecord = { scope?: ReplicaScope; key?: string; snapshot: ReplicaSnapshot };
type ReplicaDatabase = Dexie & {
  entities: Table<EntityRecord, [string, string, string]>;
  windows: Table<WindowRecord, [string, string]>;
  meta: Table<MetaRecord, [string, string]>;
  snapshots: Table<LegacySnapshotRecord, string>;
};

const defaultReplicaScope: ReplicaScope = "default";
const replicaSchemaVersion = 6;
const windowCursorsKey = "windowCursors";
// Bound native IDB request bursts so another database's durable intent journal
// can run between batches. Four-row batches made medium snapshots spend most
// of their time on native request round trips. Keep one atomic transaction.
const writeBatchSize = 32;
const writeIndexBudget = 64;
const windowBatchSize = 64;
const windowBatchBytes = 16 * 1024;
const windowEncoder = new TextEncoder();

function isStaleWindowCursor(before: ReplicaCursor | undefined, next: ReplicaCursor | undefined): boolean {
  return Boolean(before && (!next || (before.epoch === next.epoch && before.revision > next.revision)));
}

function applyWindowCursor(window: ReplicaWindow, entry: WindowCursorEntry | undefined): ReplicaWindow {
  if (!entry?.cursor) return window;
  if (window.cursor && (window.cursor.epoch !== entry.cursor.epoch || window.cursor.revision >= entry.cursor.revision)) {
    return window;
  }
  return { ...window, cursor: entry.cursor };
}

// Small replica checkpoints usually change only a few rows. IndexedDB getAll
// avoids a JS/Dexie continuation per row. The fallback remains streaming so a
// large peer update cannot pull an unbounded table into a temporary array.
async function visitRecords<T, Key>(collection: Collection<T, Key>, visit: (record: T) => void): Promise<void> {
  const page = await collection.clone().limit(128).toArray();
  for (const record of page) visit(record);
  if (page.length === 128) await collection.clone().offset(128).each(visit);
}

/** Atomic normalized web persistence for the Gonvex Local Replica. */
export class IndexedDBLocalReplicaStorage implements LocalReplicaStorage {
  readonly supportsResidentLookup = true;
  private readonly database: ReplicaDatabase;
  private initialized?: Promise<void>;
  private readonly channel?:BroadcastChannel;
  private readonly peers=new Set<(scope:string)=>void>();

  constructor(name = "gonvex-local-replica") {
    this.database = new Dexie(name, { cache: 'disabled', indexedDB: versionedIndexedDB(Dexie.dependencies.indexedDB, replicaSchemaVersion) }) as ReplicaDatabase;
    // Gonvex owns subscription delivery and peer synchronization. These private
    // tables are never queried through Dexie.liveQuery; collecting index ranges
    // and retaining a second query cache duplicates work on every replica write.
    this.database.unuse({ stack: 'dbcore', name: 'Cache' });
    this.database.unuse({ stack: 'dbcore', name: 'Observability' });
    this.channel = typeof BroadcastChannel === 'function' ? new BroadcastChannel(`gonvex-replica:${name}`) : undefined;
    if(this.channel) this.channel.onmessage=event=>{if(typeof event.data?.scope==='string')for(const listener of this.peers)listener(event.data.scope);};
    this.database.version(1).stores({ snapshots: "&key" });
    // IndexedDB cannot change an object store's primary key in place. Stage the
    // ownerless v1 checkpoint, recreate the store, then copy it into the default
    // scope. Dexie runs these steps and normalization in one version transaction;
    // failure restores the original v1 store and every source row.
    this.database.version(1.1).stores({ snapshotMigration: "&key" }).upgrade(async transaction => {
      const records = await transaction.table("snapshots").toArray() as LegacySnapshotRecord[];
      if (records.length > 1) throw new Error("Ambiguous ownerless replica snapshots require explicit recovery.");
      await transaction.table("snapshotMigration").bulkPut(records);
    });
    this.database.version(1.2).stores({ snapshots: null });
    this.database.version(1.3).stores({ snapshots: "&scope" }).upgrade(async transaction => {
      const records = await transaction.table("snapshotMigration").toArray() as LegacySnapshotRecord[];
      for (const record of records) {
        await transaction.table("snapshots").put({ scope: defaultReplicaScope, snapshot: record.snapshot });
      }
    });
    this.database.version(1.4).stores({ snapshotMigration: null });
    this.database.version(2).stores({ snapshots: "&scope" }).upgrade(async (transaction) => {
      await transaction.table("snapshots").toCollection().modify((record: LegacySnapshotRecord & { key?: string }) => {
        record.scope = defaultReplicaScope;
        delete record.key;
      });
    });
    this.database.version(3).stores({
      entities: "[scope+entity+id], scope, [scope+entity]",
      windows: "[scope+signature], scope",
      meta: "[scope+key], scope",
      // Retain the old table only as a one-time upgrade source. It is never
      // read after initialization and is removed from the active schema.
      snapshots: "&scope",
    }).upgrade(async (transaction) => {
      const snapshots = await transaction.table("snapshots").toArray() as LegacySnapshotRecord[];
      const entities = transaction.table("entities");
      const windows = transaction.table("windows");
      const meta = transaction.table("meta");
      for (const record of snapshots) {
        const scope = record.scope ?? defaultReplicaScope;
        const snapshot = record.snapshot;
        for (const [entity, rows] of Object.entries(snapshot.entities ?? {})) {
          for (const [id, value] of Object.entries(rows)) {
            await entities.put({ scope, entity, id, value: JSON.stringify(value) });
          }
        }
        for (const [signature, window] of Object.entries(snapshot.liveQueries ?? {})) {
          await windows.put({ scope, signature, value: JSON.stringify(window) });
        }
        if (snapshot.cursor) {
          await meta.put({ scope, key: "cursor", value: JSON.stringify(snapshot.cursor) });
        }
      }
      // The upgrade transaction is atomic: only remove the legacy full
      // snapshots after every entity/window/cursor has been copied into the
      // normalized stores. Keeping the source rows would retain a second,
      // row-bearing server-state store indefinitely.
      await transaction.table("snapshots").clear();
    });
    this.database.version(4).stores({
      entities: '[scope+entity+id], scope, [scope+entity], *lookupKeys',
    }).upgrade(async transaction => {
      await transaction.table('entities').toCollection().modify((record: EntityRecord) => {
        record.lookupKeys = entityRecord(record.scope, record.entity, record.id, JSON.parse(record.value)).lookupKeys;
      });
    });
    this.database.version(5).stores({
      entities:'[scope+entity+id], scope, [scope+entity], *lookupKeys, [scope+sequence]',
      windows:'[scope+signature], scope, [scope+sequence]',
    });
    // Version 6 fences pre-v6 SDK tabs via IndexedDB versionchange and
    // versionedIndexedDB before authoritative cursor-only watermarks are stored
    // in meta['windowCursors'] without rewriting window membership blobs.
    this.database.version(replicaSchemaVersion).stores({
      entities:'[scope+entity+id], scope, [scope+entity], *lookupKeys, [scope+sequence]',
      windows:'[scope+signature], scope, [scope+sequence]',
    });
  }

  subscribePeer(listener:(scope:string)=>void) {this.peers.add(listener);return()=>{this.peers.delete(listener);};}

  private async nextSequence(scope:string):Promise<number> {
    const prior=await this.database.meta.get([scope,'sequence']);
    const previousSequence=Number(prior?.value ?? 0);
    await assertReplicaSequence(this.database, scope, prior, previousSequence);
    if (!Number.isSafeInteger(previousSequence) || previousSequence < 0 || previousSequence === Number.MAX_SAFE_INTEGER) {
      throw new Error('Invalid or exhausted replica storage sequence.');
    }
    const sequence=previousSequence+1;
    await this.database.meta.put({scope,key:'sequence',value:String(sequence)});
    return sequence;
  }

  private async commit(scope: ReplicaScope, run: (sequence: number, changes: ReplicaStorageChanges) => Promise<void>): Promise<ReplicaStorageCommit> {
    await this.initialize();
    const receipt = await this.database.transaction('rw', this.database.entities, this.database.windows, this.database.meta, async () => {
      const sequence = await this.nextSequence(scope);
      const changes: ReplicaStorageChanges = { sequence, entities: Object.create(null), windows: Object.create(null) };
      await run(sequence, changes);
      return { scope, previousSequence: sequence - 1, sequence, changes };
    });
    // Dexie's transaction promise resolves after native commit. An abort must
    // expose neither these private post-images nor a peer notification.
    this.channel?.postMessage({ scope });
    return receipt;
  }

  private recordRow(changes: ReplicaStorageChanges, entity: string, id: string, record: EntityRecord | undefined) {
    (changes.entities[entity] ??= Object.create(null))[id] = !record || record.deleted ? null : JSON.parse(record.value);
  }

  private async captureRows(scope: string, entity: string, ids: readonly string[], changes: ReplicaStorageChanges) {
    for (let offset = 0; offset < ids.length; offset += writeBatchSize) {
      const batch = ids.slice(offset, offset + writeBatchSize);
      const records = await this.database.entities.bulkGet(batch.map(id => [scope, entity, id]) as [string, string, string][]);
      for (const [index, id] of batch.entries()) this.recordRow(changes, entity, id, records[index]);
    }
  }

  private versionedRecord(scope:string,entity:string,id:string,row:ReplicaRow|null,cursor:ReplicaCursor|undefined,sequence:number,previous:EntityRecord|undefined):EntityRecord {
    const resolved=cursor ?? {epoch:previous?.authority?.epoch ?? '',revision:0};
    const before=previous ? {row:previous.deleted ? null : JSON.parse(previous.value),authority:previous.authority ?? {epoch:resolved.epoch,fields:{}}} : undefined;
    const merged=mergeReplicaRecord(before,row,resolved);
    // Reconnect snapshots often repeat the same projected values/revisions.
    // Preserve the stored record for a no-op; a revision-only advance reuses
    // its serialized value and secondary keys while updating authority.
    if (previous && merged === before) return previous;
    if (previous && before && merged.row === before.row) return {...previous, authority:merged.authority, sequence};
    const record=merged.row ? entityRecord(scope,entity,id,merged.row) : {scope,entity,id,value:'null',lookupKeys:[],deleted:true};
    return {...record,authority:merged.authority,sequence};
  }

  private async writeEntity(scope:string,entity:string,id:string,row:ReplicaRow|null,cursor:ReplicaCursor|undefined,sequence:number,changes?:ReplicaStorageChanges) {
    const previous=await this.database.entities.get([scope,entity,id]);
    const record=this.versionedRecord(scope,entity,id,row,cursor,sequence,previous);
    if (record !== previous) await this.database.entities.put(record);
    if (changes) this.recordRow(changes, entity, id, record);
    return record;
  }

  private async writeRecords(records: readonly EntityRecord[]) {
    // A row may update dozens of multiEntry keys. Bound the native index work,
    // rather than just the request count, so a wide snapshot cannot monopolize
    // IndexedDB while another database admits a durable interactive intent.
    // Await only IDB work and retain the enclosing atomic transaction.
    let batch: EntityRecord[] = [];
    let weight = 0;
    for (const record of records) {
      // Primary key, scope, entity and sequence indexes accompany lookupKeys.
      // A single wider row remains indivisible; never split its native write.
      const nextWeight = 4 + (record.lookupKeys?.length ?? 0);
      if (batch.length && weight + nextWeight > writeIndexBudget) {
        await this.database.entities.bulkPut(batch);
        batch = []; weight = 0;
      }
      batch.push(record); weight += nextWeight;
    }
    if (batch.length) await this.database.entities.bulkPut(batch);
  }

  private async writeRows(scope:string,entity:string,key:string,rows:readonly ReplicaRow[],cursor:ReplicaCursor|undefined,sequence:number,changes?:ReplicaStorageChanges) {
    return this.writeRowEntries(scope,entity,rows.map(row=>[String(row[key]),row]),cursor,sequence,changes);
  }

  private async writeRowEntries(scope:string,entity:string,rows:readonly (readonly [string,ReplicaRow])[],cursor:ReplicaCursor|undefined,sequence:number,changes?:ReplicaStorageChanges) {
    // Bounded batches retain only the incoming rows and their previous values.
    for(let offset=0;offset<rows.length;offset+=writeBatchSize) {
      const batch=rows.slice(offset,offset+writeBatchSize);
      const prior=await this.database.entities.bulkGet(batch.map(([id])=>[scope,entity,id]) as [string,string,string][]);
      const resolved = batch.map(([id,row],index)=>this.versionedRecord(scope,entity,id,row,cursor,sequence,prior[index]));
      const records = resolved.filter((record,index)=>record !== prior[index]);
      if (records.length) await this.writeRecords(records);
      if (changes) {
        // Capture unchanged rejected records as well as writes. With duplicate
        // IDs, an unchanged later attempt issues no put, so the last actual put
        // in this batch remains the post-image. Keep the existing write order.
        const postImages = new Map<string, EntityRecord>();
        for (const [index, record] of resolved.entries()) {
          if (!postImages.has(record.id) || record !== prior[index]) postImages.set(record.id, record);
        }
        for (const record of postImages.values()) this.recordRow(changes, entity, record.id, record);
      }
    }
  }

  private async readWindowCursors(scope: string): Promise<WindowCursorMap> {
    const record = await this.database.meta.get([scope, windowCursorsKey]);
    return record ? JSON.parse(record.value) as WindowCursorMap : Object.create(null);
  }

  private async saveWindowCursors(scope: string, cursors: WindowCursorMap): Promise<void> {
    await this.database.meta.put({ scope, key: windowCursorsKey, value: JSON.stringify(cursors) });
  }

  private async writeWindows(scope:string,windows:readonly ReplicaWindow[],sequence:number,changes?:ReplicaStorageChanges) {
    // Small/empty windows need few native round trips; large memberships must
    // not share an unbounded burst. A single window remains indivisible. Every
    // flush still belongs to the caller's original atomic transaction.
    const windowCursors = await this.readWindowCursors(scope);
    let cursorsChanged = false;
    let batch: Array<{ window: ReplicaWindow; value: string }> = [];
    let bytes = 0;
    let accepted = true;
    const flush = async () => {
      if (!batch.length) return;
      const prior=await this.database.windows.bulkGet(batch.map(({window})=>[scope,window.signature]) as [string,string][]);
      await this.database.windows.bulkPut(batch.flatMap(({window,value},index)=>{
        const record=prior[index];
        const parsed=record && !record.deleted ? JSON.parse(record.value) as ReplicaWindow : undefined;
        const before=parsed ? applyWindowCursor(parsed, windowCursors[window.signature]) : undefined;
        if(isStaleWindowCursor(before?.cursor, window.cursor)) {
          accepted = false;
          if (!windowCursors[window.signature] && before) {
            windowCursors[window.signature] = { cursor: before.cursor, sequence: record!.sequence ?? sequence };
            cursorsChanged = true;
          }
          if (changes) changes.windows[window.signature] = before!;
          return [{...record!,sequence,value: before !== parsed ? JSON.stringify(before) : record!.value}];
        }
        windowCursors[window.signature] = { cursor: window.cursor, sequence };
        cursorsChanged = true;
        // Serialization already isolates persisted values. Copying ordered IDs
        // and large integrity maps before stringifying doubled temporary memory
        // for every cursor-only checkpoint.
        if (changes) changes.windows[window.signature] = JSON.parse(value) as ReplicaWindow;
        return [{scope,sequence,signature:window.signature,value}];
      }));
      batch = []; bytes = 0;
    };
    for (const window of windows) {
      const value = JSON.stringify({ ...window, kind: window.kind ?? 'live', key: window.key ?? 'id' });
      const size = windowEncoder.encode(value).byteLength;
      if (batch.length && (batch.length >= windowBatchSize || bytes + size > windowBatchBytes)) await flush();
      batch.push({ window, value }); bytes += size;
    }
    await flush();
    if (cursorsChanged) await this.saveWindowCursors(scope, windowCursors);
    return accepted;
  }

  private async saveCursor(scope:string,cursor:ReplicaCursor|undefined) {
    if(!cursor)return;
    const epoch=await this.database.meta.get([scope,'epoch']);
    if(epoch && JSON.parse(epoch.value).current!==cursor.epoch)throw new Error('This tab has an obsolete replica epoch. Reconnect before continuing.');
    const prior=await this.database.meta.get([scope,'cursor']);
    const before=prior ? JSON.parse(prior.value) as ReplicaCursor : undefined;
    if(before?.epoch===cursor.epoch && before.revision>cursor.revision)return;
    await this.database.meta.put({scope,key:'cursor',value:JSON.stringify(cursor)});
  }

  private async acceptEpoch(scope:string,cursor:ReplicaCursor|undefined,sequence:number) {
    if(!cursor)return false;
    const prior=await this.database.meta.get([scope,'epoch']);
    const legacyCursor=prior ? undefined : await this.database.meta.get([scope,'cursor']);
    const state=prior ? JSON.parse(prior.value) as {current:string;retired:string[]} : legacyCursor ? {current:(JSON.parse(legacyCursor.value) as ReplicaCursor).epoch,retired:[]} : undefined;
    if(state?.current===cursor.epoch) {
      if(!prior)await this.database.meta.put({scope,key:'epoch',value:JSON.stringify(state)});
      return false;
    }
    if(state?.retired.includes(cursor.epoch))throw new Error('This tab has an obsolete replica epoch. Reconnect before continuing.');
    if(state) {
      await this.database.entities.where('scope').equals(scope).delete();
      await this.database.windows.where('scope').equals(scope).delete();
      await this.database.meta.delete([scope, windowCursorsKey]);
      await this.database.meta.put({scope,key:'resetSequence',value:String(sequence)});
    }
    await this.database.meta.put({scope,key:'epoch',value:JSON.stringify({current:cursor.epoch,retired:state ? [...state.retired,state.current] : []})});
    return Boolean(state);
  }

  private async pruneRows(scope:string,window:ReplicaWindow,ids:readonly string[],cursor:ReplicaCursor|undefined,sequence:number,changes?:ReplicaStorageChanges) {
    if(!ids.length)return;
    const retained=new Set<string>();
    await visitRecords(this.database.windows.where('scope').equals(scope),record=>{
      if(record.deleted || record.signature===window.signature)return;
      const other=JSON.parse(record.value) as ReplicaWindow;
      if(other.entity===window.entity)for(const id of other.ids)retained.add(id);
    });
    for(const id of ids)if(!retained.has(id))await this.writeEntity(scope,window.entity,id,null,cursor,sequence,changes);
    // Another durable owner can retain a row that the caller's candidate maps
    // removed. Its unchanged post-image is still an own-write correction.
    if (changes) await this.captureRows(scope, window.entity, ids.filter(id => retained.has(id)), changes);
  }

  async readChanges(scope:string,afterSequence:number,interest?:{rows:Record<string,string[]>;hasRow?:(entity:string,id:string)=>boolean;windows:string[];availableRows:number;availableBytes:number;maxRows:number;maxBytes:number}):Promise<ReplicaStorageChanges> {
    await this.initialize();
    return this.database.transaction('r',this.database.entities,this.database.windows,this.database.meta,async()=>{
      const sequence=await readReplicaSequence(this.database,scope);
      const reset=afterSequence < Number((await this.database.meta.get([scope,'resetSequence']))?.value ?? 0);
      const changes:ReplicaStorageChanges={sequence,reset,entities:{},windows:{}};
      if(sequence===afterSequence)return changes;
      const wanted=interest ? new Map(Object.entries(interest.rows).map(([table,ids])=>[table,new Set(ids)])) : undefined;
      let availableRows=interest ? reset ? interest.maxRows : interest.availableRows : 0;
      let availableBytes=interest ? reset ? interest.maxBytes : interest.availableBytes : 0;
      const windowCursors = await this.readWindowCursors(scope);
      const seenWindows = new Set<string>();
      const windows=reset ? this.database.windows.where('scope').equals(scope) : this.database.windows.where('[scope+sequence]').between([scope,afterSequence],[scope,sequence],false,true);
      await visitRecords(windows,record=>{
        seenWindows.add(record.signature);
        const window:ReplicaWindow|null=record.deleted ? null : applyWindowCursor(JSON.parse(record.value) as ReplicaWindow, windowCursors[record.signature]);
        changes.windows[record.signature]=window;
        if(window && wanted && interest?.windows.includes(record.signature)){
          let ids=wanted.get(window.entity);if(!ids){ids=new Set();wanted.set(window.entity,ids);}
          for(const id of window.ids)ids.add(id);
        }
      });
      if (!reset) {
        const cursorUpdated = Object.entries(windowCursors)
          .filter(([signature, entry]) => !seenWindows.has(signature) && entry.sequence > afterSequence && entry.sequence <= sequence)
          .map(([signature]) => signature);
        for (let offset = 0; offset < cursorUpdated.length; offset += windowBatchSize) {
          const batch = cursorUpdated.slice(offset, offset + windowBatchSize);
          const records = await this.database.windows.bulkGet(batch.map(signature => [scope, signature]) as [string, string][]);
          for (const record of records) {
            if (!record || record.deleted) continue;
            const window = applyWindowCursor(JSON.parse(record.value) as ReplicaWindow, windowCursors[record.signature]);
            changes.windows[record.signature] = window;
            if (wanted && interest?.windows.includes(record.signature)) {
              let ids = wanted.get(window.entity); if (!ids) { ids = new Set(); wanted.set(window.entity, ids); }
              for (const id of window.ids) ids.add(id);
            }
          }
        }
      }
      const rows=reset ? this.database.entities.where('scope').equals(scope) : this.database.entities.where('[scope+sequence]').between([scope,afterSequence],[scope,sequence],false,true);
      await visitRecords(rows,record=>{
        if(wanted && !wanted.get(record.entity)?.has(record.id) && !interest?.hasRow?.(record.entity,record.id)){
          const size=record.value.length*2+256;
          if(record.deleted || availableRows<=0 || availableBytes<size)return;
          availableRows--;availableBytes-=size;
        }
        (changes.entities[record.entity]??={})[record.id]=record.deleted ? null : JSON.parse(record.value);
      });
      return changes;
    });
  }

  private initialize() {
    return this.initialized ??= this.database.open().then(() => undefined);
  }

  async withReadView<T>(scope: string, coverage: ReadCoverage, run: (view: ReducerReadView) => Promise<T>): Promise<T> {
    await this.initialize();
    return this.database.transaction('r', this.database.entities, this.database.windows, this.database.meta, async () => {
      await readReplicaSequence(this.database,normalizeScope(scope));
      // Database reads run normally in this transaction. Dexie.waitFor must
      // never surround work that also uses this transaction; keep it limited
      // to the deterministic crypto promise supplied by the ID allocator.
      return run({ ...indexedDBReadView(this.database.entities, normalizeScope(scope), coverage),
        keepAliveFor: promise => Dexie.waitFor(promise),
      });
    });
  }

  async listScopes(): Promise<string[]> {
    await this.initialize();
    const [entities, windows, meta] = await Promise.all([
      this.database.entities.orderBy("scope").uniqueKeys(),
      this.database.windows.orderBy("scope").uniqueKeys(),
      this.database.meta.orderBy("scope").uniqueKeys(),
    ]);
    return [...new Set([...entities, ...windows, ...meta].map(String))];
  }

  async loadSession(scope: string): Promise<import("./local-replica.js").LocalReplicaSession | undefined> {
    await this.initialize();
    const record = await this.database.meta.get([scope, "session"]);
    return record ? JSON.parse(record.value) : undefined;
  }

  async saveSession(scope: string, session: import("./local-replica.js").LocalReplicaSession | undefined): Promise<void> {
    await this.initialize();
    if (session) await this.database.meta.put({ scope, key: "session", value: JSON.stringify(session) });
    else await this.database.meta.delete([scope, "session"]);
  }

  async load(scope: ReplicaScope = defaultReplicaScope): Promise<ReplicaSnapshot | undefined> {
    await this.initialize();
    const normalizedScope = normalizeScope(scope);
    return this.database.transaction('r',this.database.entities,this.database.windows,this.database.meta,async()=>{
    const storageSequence=await readReplicaSequence(this.database,normalizedScope);
    const [entityRecords, windowRecords, cursor, windowCursors] = await Promise.all([
      this.database.entities.where("scope").equals(normalizedScope).toArray(),
      this.database.windows.where("scope").equals(normalizedScope).toArray(),
      this.database.meta.get([normalizedScope, "cursor"]),
      this.readWindowCursors(normalizedScope),
    ]);
    if (entityRecords.length === 0 && windowRecords.length === 0 && !cursor) return undefined;
    const entities: ReplicaSnapshot["entities"] = {};
    for (const record of entityRecords) if(!record.deleted) (entities[record.entity] ??= {})[record.id] = JSON.parse(record.value) as ReplicaRow;
    const liveQueries: ReplicaSnapshot["liveQueries"] = {};
    for (const record of windowRecords) if(!record.deleted) liveQueries[record.signature] = applyWindowCursor(JSON.parse(record.value) as ReplicaWindow, windowCursors[record.signature]);
    return {
      storageSequence,
      cursor: cursor ? JSON.parse(cursor.value) : undefined,
      entities,
      liveQueries,
    };
    });
  }

  readonly ownsWorkingSetRows = true;
  readonly ownsHydratedRows = true;

  async loadWorkingSet(scope:string,budget:{maxRows:number;maxBytes:number;preferredWindows?:readonly string[]}):Promise<ReplicaSnapshot|undefined> {
    await this.initialize();
    return this.database.transaction('r',this.database.entities,this.database.windows,this.database.meta,async()=>{
      const storageSequence=await readReplicaSequence(this.database,scope);
      const entities:ReplicaSnapshot['entities']={},liveQueries:ReplicaSnapshot['liveQueries']={},partial=new Set<string>();
      let bytes=0,count=0,hasRows=false,full=false;
      // Membership metadata is small compared with row values. Recover exact
      // retained/live windows before an alphabetical scan of unrelated tables.
      const windowCursors = await this.readWindowCursors(scope);
      await visitRecords(this.database.windows.where('scope').equals(scope),record=>{
        if(!record.deleted)liveQueries[record.signature]=applyWindowCursor(JSON.parse(record.value) as ReplicaWindow, windowCursors[record.signature]);
      });
      const live = Object.values(liveQueries).filter(window=>window.kind==='live')
        .sort((a,b)=>(b.cursor?.revision??0)-(a.cursor?.revision??0));
      const preferred=[...new Set([...(budget.preferredWindows??[]),...live.map(window=>window.signature)])];
      for (const signature of preferred) {
        const window=liveQueries[signature];
        if(!window)continue;
        for (let offset = 0; offset < window.ids.length && !full; offset += 256) {
          const records = await this.database.entities.bulkGet(window.ids.slice(offset,offset+256).map(id => [scope,window.entity,id]) as [string,string,string][]);
          for (const row of records) {
            if (!row || row.deleted || entities[row.entity]?.[row.id]) continue;
            const size = row.value.length * 2 + 256;
            if (count >= budget.maxRows || bytes + size > budget.maxBytes) { full = true; break; }
            (entities[row.entity] ??= {})[row.id] = JSON.parse(row.value);
            hasRows = true; bytes += size; count++;
          }
        }
      }
      // getAll-backed pages avoid one JS/Dexie cursor continuation per row.
      // Keep both temporary decoding and retained rows bounded independently.
      let after: [string, string, string] | undefined;
      while (!full) {
        const page = await this.database.entities.where('[scope+entity+id]')
          .between(after ?? [scope], [scope, []], !after, false)
          .limit(Math.min(256, Math.max(1, budget.maxRows - count + 1))).toArray();
        if (!page.length) break;
        for (const record of page) {
          if (record.deleted || entities[record.entity]?.[record.id]) continue;
          hasRows = true;
          const size = record.value.length * 2 + 256;
          if (count >= budget.maxRows || bytes + size > budget.maxBytes) { partial.add(record.entity); full = true; break; }
          (entities[record.entity] ??= {})[record.id] = JSON.parse(record.value);
          bytes += size; count++;
        }
        const last = page[page.length - 1]!;
        after = [last.scope, last.entity, last.id];
      }
      for(const window of Object.values(liveQueries))
        if(window.ids.some(id=>!entities[window.entity]?.[id]))partial.add(window.entity);
      const cursor=await this.database.meta.get([scope,'cursor']);
      if(!hasRows && !Object.keys(liveQueries).length && !cursor)return undefined;
      return {entities,liveQueries,residentPartialTables:[...partial],cursor:cursor?JSON.parse(cursor.value):undefined,storageSequence};
    });
  }

  async loadEntityRows(scope:string,entity:string,ids:readonly string[]):Promise<Array<{id:string;row:ReplicaRow}>> {
    await this.initialize();
    return this.database.transaction('r',this.database.entities,this.database.windows,this.database.meta,async()=>{
    await readReplicaSequence(this.database,scope);
    const rows:Array<{id:string;row:ReplicaRow}>=[];
    for(let offset=0;offset<ids.length;offset+=500){
      const records=await this.database.entities.bulkGet(ids.slice(offset,offset+500).map(id=>[scope,entity,id]) as [string,string,string][]);
      for(const record of records)if(record && !record.deleted)rows.push({id:record.id,row:JSON.parse(record.value)});
    }
    return rows;
    });
  }

  async loadWindowRows(scope:string,signature:string) {
    await this.initialize();
    return this.database.transaction('r',this.database.entities,this.database.windows,this.database.meta,async()=>{
      await readReplicaSequence(this.database,scope);
      const [record, windowCursors]=await Promise.all([
        this.database.windows.get([scope,signature]),
        this.readWindowCursors(scope),
      ]);
      if(!record || record.deleted)return undefined;
      const window:ReplicaWindow=applyWindowCursor(JSON.parse(record.value) as ReplicaWindow, windowCursors[signature]);
      // Large replica windows otherwise issue one IndexedDB get per member.
      // Scan getAll-backed pages in this same read transaction, retaining only
      // exact window membership. Small/sparse live windows keep indexed gets.
      if (window.kind === 'replica' && window.ids.length > 2048) {
        const positions = new Map(window.ids.map((id,index) => [id,index]));
        const rows = new Array<ReplicaRow | undefined>(window.ids.length);
        let count = 0;
        let after: string | undefined;
        while (count < positions.size) {
          const page = await this.database.entities.where('[scope+entity+id]')
            .between(after === undefined ? [scope,window.entity] : [scope,window.entity,after],
              [scope,window.entity,[]], after === undefined, false)
            .limit(256).toArray();
          if (!page.length) break;
          for (const row of page) {
            const index = positions.get(row.id);
            if (!row.deleted && index !== undefined) {
              rows[index] = JSON.parse(row.value);
              count++;
            }
          }
          after = page[page.length - 1]!.id;
        }
        return {window,rows:rows.filter((row): row is ReplicaRow => row !== undefined)};
      }
      return {window,rows:(await this.loadEntityRows(scope,window.entity,window.ids)).map(entry=>entry.row)};
    });
  }

  async applyTransaction(transaction: ReplicaTransaction, _snapshot: ReplicaSnapshot, scope: ReplicaScope = defaultReplicaScope): Promise<ReplicaStorageCommit> {
    const normalizedScope = normalizeScope(scope);
    return this.commit(normalizedScope, async (sequence, changes) => {
      changes.reset = await this.acceptEpoch(normalizedScope,transaction.cursor,sequence);
      const grouped = new Map<string, {entity: string; id: string; changes: ReplicaTransaction['changes']}>();
      const attemptedDeletes = new Map<string, Set<string>>();
      for (const change of transaction.changes) {
        const key = JSON.stringify([change.entity, change.id]);
        let entry = grouped.get(key);
        if (!entry) { entry = {entity: change.entity, id: change.id, changes: []}; grouped.set(key, entry); }
        entry.changes.push(change);
        if (change.operation === 'delete') {
          let ids = attemptedDeletes.get(change.entity);
          if (!ids) { ids = new Set(); attemptedDeletes.set(change.entity, ids); }
          ids.add(change.id);
        }
      }
      const entries = [...grouped.values()];
      const deleted = new Map<string, Set<string>>();
      for (let offset = 0; offset < entries.length; offset += writeBatchSize) {
        const batch = entries.slice(offset, offset + writeBatchSize);
        const previous = await this.database.entities.bulkGet(batch.map(entry => [normalizedScope, entry.entity, entry.id]) as [string, string, string][]);
        const records: EntityRecord[] = [];
        for (const [index, entry] of batch.entries()) {
          let record = previous[index];
          for (const change of entry.changes) {
            if (change.operation !== 'delete' && !change.newValue) continue;
            record = this.versionedRecord(normalizedScope, entry.entity, entry.id, change.operation === 'delete' ? null : change.newValue!, transaction.cursor, sequence, record);
          }
          this.recordRow(changes, entry.entity, entry.id, record);
          if (!record) continue;
          // Snapshots can already cover a delayed or repeated transaction.
          // Preserve per-field authority, but do not rewrite an unchanged row
          // and all its indexes while another database admits a user intent.
          if (record !== previous[index]) records.push(record);
          if (record.deleted) {
            let ids = deleted.get(entry.entity);
            if (!ids) { ids = new Set(); deleted.set(entry.entity, ids); }
            ids.add(entry.id);
          }
        }
        if (records.length) await this.writeRecords(records);
      }
      if (deleted.size || attemptedDeletes.size) {
        const [windows, windowCursors] = await Promise.all([
          this.database.windows.where('scope').equals(normalizedScope).toArray(),
          this.readWindowCursors(normalizedScope),
        ]);
        const changed: WindowRecord[] = [];
        for (const record of windows) {
          if (record.deleted) continue;
          const window = applyWindowCursor(JSON.parse(record.value) as ReplicaWindow, windowCursors[record.signature]);
          const ids = deleted.get(window.entity);
          const removesMember = ids && window.ids.some(id => ids.has(id));
          const attempted = attemptedDeletes.get(window.entity);
          const correctOwner = attempted && window.ids.some(id => attempted.has(id));
          if (!removesMember && !correctOwner) continue;
          if (removesMember && !(window.cursor?.epoch === transaction.cursor.epoch && window.cursor.revision > transaction.cursor.revision)) {
            window.ids = window.ids.filter(id => !ids!.has(id));
            changed.push({...record, sequence, value: JSON.stringify(window)});
          }
          // Include unchanged owners after a rejected delete, and owners whose
          // newer window certificate prevented an otherwise accepted removal.
          changes.windows[window.signature] = window;
        }
        if (changed.length) await this.database.windows.bulkPut(changed);
      }
      // Explicit memberships run last, just as before. Their final post-images
      // supersede any owner correction or entity-delete membership edit above.
      if (transaction.memberships?.length) await this.writeWindows(normalizedScope,transaction.memberships,sequence,changes);
      await this.saveCursor(normalizedScope,transaction.cursor);
    });
  }

  async advanceWatermark(
    windows: readonly ReplicaWindow[],
    cursor: ReplicaSnapshot["cursor"],
    scope: ReplicaScope = defaultReplicaScope,
  ): Promise<void | ReplicaMetadataCommit> {
    await this.initialize();
    const normalizedScope = normalizeScope(scope);
    // Read the last entity position for counter integrity. A watermark changes
    // only window cursor metadata and the scope cursor; it never rewrites
    // entity rows or already-persisted membership payloads.
    const receipt = await this.database.transaction("rw", this.database.entities, this.database.windows, this.database.meta, async () => {
      const sequence=await this.nextSequence(normalizedScope);
      const windowCursors = await this.readWindowCursors(normalizedScope);
      let accepted = true;
      let cursorsChanged = false;
      const fallback: ReplicaWindow[] = [];
      for (const window of windows) {
        const prior = windowCursors[window.signature];
        if (prior === undefined) {
          fallback.push(window);
          continue;
        }
        if (isStaleWindowCursor(prior.cursor, window.cursor)) {
          accepted = false;
          continue;
        }
        windowCursors[window.signature] = { cursor: window.cursor, sequence };
        cursorsChanged = true;
      }
      if (cursorsChanged) await this.saveWindowCursors(normalizedScope, windowCursors);
      if (fallback.length) {
        const fallbackAccepted = await this.writeWindows(normalizedScope, fallback, sequence);
        if (!fallbackAccepted) accepted = false;
      }
      await this.saveCursor(normalizedScope,cursor);
      if (accepted && windows.length) return { scope: normalizedScope, previousSequence: sequence - 1, sequence };
    });
    this.channel?.postMessage({scope:normalizedScope});
    return receipt;
  }

  async replaceWindow(window: ReplicaWindow, snapshot: ReplicaSnapshot, scope: ReplicaScope = defaultReplicaScope, projection?:readonly ReplicaRow[], context?: ReplicaWindowWriteContext): Promise<ReplicaStorageCommit> {
    const normalizedScope = normalizeScope(scope);
    return this.commit(normalizedScope, async (sequence, changes) => {
      changes.reset = await this.acceptEpoch(normalizedScope,window.cursor ?? snapshot.cursor,sequence);
      // A window replacement owns only its projected entity rows. Rewriting the
      // complete normalized replica for every snapshot made startup quadratic:
      // each newly opened collection persisted every entity loaded by all prior
      // collections, and `replica.ready` repeated the same work. Persist this
      // window atomically while leaving unrelated entity tables untouched.
      const rows = () => snapshot.entities[window.entity] ?? {};
      const previousRecord = await this.database.windows.get([normalizedScope, window.signature]);
      if (previousRecord && !previousRecord.deleted) {
        const previous = JSON.parse(previousRecord.value) as ReplicaWindow;
        const nextIDs = new Set(window.ids);
        await this.pruneRows(normalizedScope,window,previous.ids.filter(id=>!nextIDs.has(id) && rows()[id]===undefined),window.cursor ?? snapshot.cursor,sequence,changes);
      }
      await this.writeRows(normalizedScope,window.entity,window.key,projection ?? window.ids.flatMap(id=>rows()[id] ? [rows()[id]!] : []),window.cursor ?? snapshot.cursor,sequence,changes);
      await this.writeWindows(normalizedScope,[window],sequence,changes);
      await this.captureRows(normalizedScope, window.entity, context?.removedIDs ?? [], changes);
      await this.saveCursor(normalizedScope,snapshot.cursor);
    });
  }

  async applyWindowDelta(window: ReplicaWindow, delta: { upserts: ReplicaRow[]; deleted: string[] }, snapshot: ReplicaSnapshot, scope: ReplicaScope = defaultReplicaScope): Promise<ReplicaMetadataCommit | ReplicaStorageCommit> {
    const normalizedScope = normalizeScope(scope);
    let exactMetadata = false;
    const receipt = await this.commit(normalizedScope, async (sequence, changes) => {
      const reset = changes.reset = await this.acceptEpoch(normalizedScope,window.cursor ?? snapshot.cursor,sequence);
      const rows = delta.deleted.length ? snapshot.entities[window.entity] ?? {} : {};
      await this.pruneRows(normalizedScope,window,delta.deleted.filter(id=>rows[id]===undefined),window.cursor ?? snapshot.cursor,sequence,changes);
      await this.writeRows(normalizedScope,window.entity,window.key,delta.upserts,window.cursor ?? snapshot.cursor,sequence,changes);
      const metadataOnly = !reset && delta.upserts.length === 0 && delta.deleted.length === 0;
      // Preserve the accepted row-free fast path without decoding a redundant
      // window receipt. A rejected checkpoint instead needs the stored window.
      const accepted = await this.writeWindows(normalizedScope,[window],sequence,metadataOnly ? undefined : changes);
      if (metadataOnly && !accepted) {
        const [record, windowCursors] = await Promise.all([
          this.database.windows.get([normalizedScope, window.signature]),
          this.readWindowCursors(normalizedScope),
        ]);
        changes.windows[window.signature] = !record || record.deleted ? null : applyWindowCursor(JSON.parse(record.value) as ReplicaWindow, windowCursors[window.signature]);
      }
      await this.saveCursor(normalizedScope,snapshot.cursor);
      exactMetadata = metadataOnly && accepted;
    });
    return exactMetadata ? { scope: receipt.scope, previousSequence: receipt.previousSequence, sequence: receipt.sequence } : receipt;
  }

  async removeWindow(signature: string, snapshot: ReplicaSnapshot, scope: ReplicaScope = defaultReplicaScope): Promise<void> {
    await this.initialize();
    const normalizedScope = normalizeScope(scope);
    await this.database.transaction("rw", this.database.entities, this.database.windows, this.database.meta, async () => {
      const sequence=await this.nextSequence(normalizedScope);
      await this.database.windows.put({scope:normalizedScope,signature,value:'null',deleted:true,sequence});
      const windowCursors = await this.readWindowCursors(normalizedScope);
      if (Object.prototype.hasOwnProperty.call(windowCursors, signature)) {
        delete windowCursors[signature];
        await this.saveWindowCursors(normalizedScope, windowCursors);
      }
      await this.saveCursor(normalizedScope,snapshot.cursor);
    });
    this.channel?.postMessage({scope:normalizedScope});
  }

  async replaceSnapshot(snapshot: ReplicaSnapshot, scope: ReplicaScope = defaultReplicaScope): Promise<void> {
    await this.initialize();
    const normalizedScope = normalizeScope(scope);
    await this.database.transaction("rw", this.database.entities, this.database.windows, this.database.meta, async () => {
      const sequence=await this.nextSequence(normalizedScope);
      await this.acceptEpoch(normalizedScope,snapshot.cursor,sequence);
      await this.database.entities.where("scope").equals(normalizedScope).delete();
      await this.database.windows.where("scope").equals(normalizedScope).delete();
      await this.database.meta.delete([normalizedScope, "cursor"]);
      await this.database.meta.delete([normalizedScope, windowCursorsKey]);
      await this.database.meta.put({scope:normalizedScope,key:'resetSequence',value:String(sequence)});
      for (const [entity, rows] of Object.entries(snapshot.entities)) {
        const entries = Object.entries(rows);
        // Empty tables have no IndexedDB work. Repeatedly awaiting already
        // resolved native async helpers can let a browser commit this transaction
        // before the next populated table is written (Dexie.PrematureCommitError).
        if (entries.length) await this.writeRowEntries(normalizedScope,entity,entries,snapshot.cursor,sequence);
      }
      const windows = Object.values(snapshot.liveQueries);
      if (windows.length) await this.writeWindows(normalizedScope,windows,sequence);
      await this.saveCursor(normalizedScope,snapshot.cursor);
    });
    this.channel?.postMessage({scope:normalizedScope});
  }

  async clear(scope: ReplicaScope = defaultReplicaScope): Promise<void> {
    await this.initialize();
    const normalizedScope = normalizeScope(scope);
    await this.database.transaction("rw", this.database.entities, this.database.windows, this.database.meta, async () => {
      const sequence=await this.nextSequence(normalizedScope);
      await this.database.entities.where("scope").equals(normalizedScope).delete();
      await this.database.windows.where("scope").equals(normalizedScope).delete();
      await this.database.meta.where("scope").equals(normalizedScope).and(record=>record.key!=='sequence' && record.key!=='epoch').delete();
      await this.database.meta.put({scope:normalizedScope,key:'resetSequence',value:String(sequence)});
    });
    this.channel?.postMessage({scope:normalizedScope});
  }

  close() {
    this.channel?.close();
    this.peers.clear();
    this.database.close();
  }
}

export function indexedDBLocalReplica(name?: string): LocalReplicaStorage {
  return new IndexedDBLocalReplicaStorage(name);
}

function normalizeScope(scope: ReplicaScope): ReplicaScope {
  return typeof scope === "string" && scope.trim() ? scope : defaultReplicaScope;
}
