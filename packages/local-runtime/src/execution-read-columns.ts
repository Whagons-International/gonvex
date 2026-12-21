import type { DataPredicate, DataRead } from "@gonvex/module-sdk";

/** Preserve keys and predicates for overlays without fetching unrelated fields. */
export function executionReadColumns(read: DataRead, key: string): string[] | undefined {
  if (!read.columns) return undefined;
  const columns = new Set([...read.columns, key]);
  const collect = (where: DataPredicate): void => {
    if ('and' in where) where.and.forEach(collect);
    else if ('or' in where) where.or.forEach(collect);
    else columns.add(where.column);
  };
  if (read.where) collect(read.where);
  for (const order of read.orderBy ?? []) columns.add(order.column);
  return [...columns];
}
