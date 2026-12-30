// What an app says about its data, once: which files are tables and what
// their columns hold. From that the app gets rows with types, and the
// chunks pane gets names for the parts of the snapshot.

import type { Engine } from './engine.js';

export type ColumnType = 'string' | 'number' | 'boolean';
type Value<T extends ColumnType> =
  T extends 'string' ? string : T extends 'number' ? number : boolean;

export interface TableDef {
  /** The Parquet file's path in the snapshot. */
  path: string;
  columns: Record<string, ColumnType>;
}

export interface Model {
  tables?: Record<string, TableDef>;
  /**
   * The part of the snapshot a file belongs to, by name, for the chunks
   * pane: files with one name are drawn together. Default: each file is
   * its own part.
   */
  part?: (path: string) => string;
}

/** A row of a table: each column, or null where the file has none. */
export type Row<T extends TableDef> = { [K in keyof T['columns']]: Value<T['columns'][K]> | null };

/** Says what the data is. The types of rows follow from it. */
export const defineModel = <const M extends Model>(model: M): M => model;

type Tables<M extends Model> = NonNullable<M['tables']>;

/** Typed reads over a snapshot. */
export class Data<M extends Model> {
  private registered = new Map<string, Promise<void>>();
  constructor(private readonly engine: Engine, private readonly model: M) {}

  /** Makes a table of the model known to SQL under its name. Done once, on first use. */
  table(name: keyof Tables<M> & string): Promise<void> {
    let ready = this.registered.get(name);
    if (!ready) {
      const def = (this.model.tables as Record<string, TableDef>)[name];
      if (!def) throw new Error(`the model has no table ${name}`);
      ready = this.engine.registerParquet(name, def.path);
      this.registered.set(name, ready);
    }
    return ready;
  }

  /**
   * Rows of one table. `where` and `order` are SQL, written by the app:
   * never put a reader's text in them without quoting it ({@link quote}).
   */
  async rows<K extends keyof Tables<M> & string>(
    name: K,
    { where, order, limit }: { where?: string; order?: string; limit?: number } = {},
  ): Promise<Row<Tables<M>[K] & TableDef>[]> {
    await this.table(name);
    const def = (this.model.tables as Record<string, TableDef>)[name]!;
    const columns = Object.keys(def.columns).map(c => `"${c.replaceAll('"', '""')}"`).join(', ');
    const sql = `select ${columns} from "${name}"` +
      (where ? ` where ${where}` : '') + (order ? ` order by ${order}` : '') +
      (limit === undefined ? '' : ` limit ${Math.floor(limit)}`);
    return this.query(sql);
  }

  /** Any one SQL statement over the tables made known so far. The caller says what a row is. */
  async query<R = Record<string, unknown>>(sql: string): Promise<R[]> {
    return JSON.parse(await this.engine.query(sql)) as R[];
  }
}

/** A string as an SQL literal. */
export const quote = (text: string): string => `'${text.replaceAll("'", "''")}'`;
