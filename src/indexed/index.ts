// IndexedTable: a sharded table with global indexes on shards of their own. See docs/rfds/RFD0003-indexed-table.md.
export { IndexedTable, type IndexedShardResult, type WriteTokens } from "./table.js";
export { GlobalIndex, type GlobalIndexStats } from "./global-index.js";
export { rangeTreeName, type GlobalIndexInfo, type IndexStatus } from "./entries.js";
export { indexedTable, IndexedTableClient, IndexContended, IndexPending, type IndexedCountQuery, type IndexedListQuery, type IndexedWriteResult } from "./client.js";
