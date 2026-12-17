---
title: "Draft: GraphAr v2 — Snapshots and Transactional Writes"
sidebar_position: 3
---

:::warning

**Status: draft for discussion.** Nothing in this document is part of the GraphAr format yet.
It extends the proposal of [#1019](https://github.com/apache/incubator-graphar/issues/1019)
(versioned datasets over copy-on-write chunks) with merge-on-read deltas for topology,
inspired by [LSMGraph](https://arxiv.org/abs/2411.06392). It is written to be implemented by a
proof of concept with two engines that share one dataset: DuckDB and Ladybug.

:::

## Goals and non-goals

Goals:

1. **Several engines read and write one dataset.** Any engine can insert, update and delete
   vertices and edges, and change the schema. Every change is an atomic commit, and every
   reader sees a consistent snapshot.
2. **Optimistic concurrency without a lock service.** Writers in different processes, or
   different engines, prepare their changes independently. At commit time, one atomic
   conditional operation of the storage decides which one wins. A losing writer validates
   against the new state and retries or aborts.
3. **Time travel.** Any retained snapshot can be read by id or by timestamp.
4. **v1 readers keep working.** They read a consistent older version of the graph: the
   original v1 dataset, or the latest *archive* (see [Archives](#archives-v1-view)). They never
   see a mix of old and new chunks.
5. **Engines read data files with their own readers.** The library turns a snapshot into a
   *scan plan*: a list of physical files with their row ranges and deletion vectors. Engines
   read Parquet and ORC natively, as duckdb-graphar does today. Merge-on-read rules are defined
   once, here, and not re-derived by each engine.

Non-goals for this draft:

- Multi-dataset transactions.
- A catalog service. The commit interface allows one later, see
  [Commit protocol](#commit-protocol).
- Object stores. The protocol is designed for them (conditional puts), but the first
  implementation targets local and POSIX file systems.
- Secondary indexes.

## Terminology

| Term | Meaning |
|------|---------|
| dataset root | The directory that contains the graph information file (`<name>.graph.yml`). |
| snapshot | An immutable, complete description of the dataset at one point in time, identified by a sequence number `n ≥ 0`. |
| commit | Creating snapshot `n+1` from base snapshot `n`. |
| type | A vertex type, or an edge type (the `src, edge, dst` triplet). |
| type manifest | An immutable file that lists every physical file of one type in one snapshot. Unchanged types share manifests across snapshots. |
| vertex chunk | As in v1: vertices `[k·cs, (k+1)·cs)` of a type, where `cs` is the vertex chunk size. |
| part | As in v1: the edges whose aligned endpoint lies in vertex chunk `p` (`adj_list/part<p>`). |
| level | A batch of edges for one `(edge type, adj list, part)`, written by one commit and read as a unit (LSM level). Every part has zero or more levels. |
| deletion vector (DV) | An immutable set of row positions marked deleted in one vertex chunk or one level. |
| archive | A snapshot that the v1 information files can describe, published through `<name>.graph.yml`. |

## Layout on storage

v2 adds a `_graphar/` directory at the dataset root. v1 readers never open it.

```text
<root>/
  ldbc.graph.yml                 # v1 head: the latest archive (snapshot 0 at first)
  person.vertex.yml ...          # v1 information files of the archive
  vertex/person/...              # data files, v1 names and new unique names
  edge/person_knows_person/...
  _graphar/
    HEAD                         # hint: number of the latest known snapshot
    snapshots/00000000000000000000.yml
    snapshots/00000000000000000001.yml
    ...
    manifests/<uuid>.parquet     # type manifests, shared by snapshots
    schema/<uuid>/...            # immutable copies of the v1 information files
```

### Physical file names

- **Data files are immutable.** A writer never overwrites or appends to a file. Changed data
  always goes to a new file.
- **New files get unique names in the same directory as their v1 counterpart.** The name is
  the v1 name, followed by `.` and a UUID, followed by the file extension. For example:
  - `vertex/person/firstName_lastName/chunk3.6f1c….parquet` (copy-on-write of vertex chunk 3);
  - `edge/person_knows_person/ordered_by_source/adj_list/part3/L-9b2e…/chunk0.parquet`
    (a new level for part 3).
  
  Because names are unique, writers never need to know the snapshot number before commit, and
  two writers never collide on a data file.
- **Snapshot files are numbered with 20 zero-padded digits**, so they sort lexicographically.
- **v1 file names stay valid.** Snapshot 0 of a dataset converted from v1 references the
  existing v1 files without copying them (see [Adopting a v1 dataset](#adopting-a-v1-dataset)).

All paths stored in snapshots and manifests are relative to the dataset root.

## Snapshot file

A snapshot file is a small YAML document:

```yaml
format: gar/v2
snapshot: 17
parent: 16
timestamp_ms: 1765900000000
operation: append            # append | update | delete | mixed | ddl | compact | archive
writer: "duckdb-graphar 0.3 / libgraphar 0.14"
schema: _graphar/schema/2f0c…/ldbc.graph.yml
archive: false               # true if this snapshot is v1-expressible and published
vertex_types:
  person:
    manifest: _graphar/manifests/7a11….parquet
    vertex_count: 10012      # high-water mark: ids 0..vertex_count-1 were allocated
    live_count: 9998         # vertex_count minus deleted vertices
edge_types:
  person_knows_person:
    manifest: _graphar/manifests/c03d….parquet
    edge_count: 180623       # live edges
summary:                     # free-form, for humans and tools
  added_vertices: { person: 12 }
  added_edges: { person_knows_person: 40 }
```

- **`schema`** points to an immutable copy of the v1 graph, vertex and edge information files.
  Every engine already parses these. A DDL commit writes a new schema copy. Types whose
  definitions are unchanged may share files with the previous schema copy.
- **Type entries** carry the counts that v1 kept in `vertex_count` and `edge_count<p>` files.
  v2 readers take counts from the snapshot and the manifests, never from count files.

## Type manifests

A type manifest is a Parquet file with one row per physical file. Engines can read it with
the same Parquet reader they use for data, and filter it by `part` or `chunk`.

| Column | Type | Meaning |
|--------|------|---------|
| `kind` | string | `vertex_group`, `vertex_dv`, `adj`, `offset`, `edge_group`, `edge_dv`. |
| `adj_list` | string, null | `ordered_by_source`, `ordered_by_dest`, `unordered_by_source`, `unordered_by_dest`. Null for vertex files. |
| `group` | string, null | Property group prefix (as in the information file). Null for `adj`, `offset`, DVs. |
| `chunk` | int64 | Vertex chunk index (vertex files) or part index (edge files). |
| `level` | int64, null | Level sequence number (edge files). Null for vertex files. |
| `edge_chunk` | int64, null | Index of the edge chunk inside the level (`adj`, `edge_group`). |
| `path` | string | File path, relative to the dataset root. |
| `row_count` | int64 | Number of rows in the file. For a DV, the number of deleted positions, so live counts per chunk or part can be computed from the manifest alone. |
| `file_size` | int64 | Size in bytes, for validation. |

Rules:

- **Unchanged types reuse manifests.** A commit writes a new manifest only for the types it
  changes, and copies the other entries from the parent snapshot. Commit cost therefore grows
  with the number of changed types, not with the size of the graph.
- **A missing `vertex_group` entry means "all nulls".** If a vertex chunk has no file for a
  property group, every row of that chunk has null values in that group. This is what makes
  adding a property group a metadata-only operation (see [DDL](#ddl)).
- **At most one DV per vertex chunk, and at most one DV per level.** Changing a DV means
  writing a new DV file and replacing the manifest entry.

## Logical content of a snapshot

This section defines what a snapshot *means*. Every reader must produce exactly this.

### Vertices

- The ids of type `T` are `0 .. vertex_count-1`. An id is never reused, and ids are never
  renumbered, except by an explicit rewrite (see [Open questions](#open-questions)).
- Vertex `id` lives in chunk `k = id / cs` at row `r = id % cs`. Each `vertex_group` file of
  chunk `k` is row-aligned with the others, as in v1.
- A vertex is **live** unless row `r` is in the `vertex_dv` of chunk `k`.
- Every `vertex_group` file of chunk `k` has exactly `width(k)` rows, where `width(k)` is
  `cs` for all chunks but the last, and `vertex_count - k·cs` for the last.

### Edges

For one `(edge type, adj list, part p)`:

- The edges are the union of all levels of `p`, minus the rows in each level's DV.
- **Each level is a small v1 sub-logical table**:
  - its `adj` files, split into edge chunks of `edge chunk size` rows, form one row space;
  - its `edge_group` files are row-aligned with its `adj` files;
  - for ordered adj lists, rows are ordered by the aligned endpoint, and the level has its own
    `offset` file;
  - the `offset` file of a level may be shorter than `width(p) + 1`. Vertices beyond its
    length have degree 0 *in that level*. This lets vertex appends leave existing levels
    untouched.
- **The order of neighbors of one vertex is unspecified**, as in v1. A reader may return the
  levels' runs in any order. *Compaction may sort by the other endpoint. Engines that need
  sorted neighbors sort them themselves.*
- **All adj lists of an edge type contain the same multiset of edges.** Every commit that
  changes the edges of a type changes all of its declared adj lists. Edge properties are
  stored per adj list, as in v1.
- **No live edge has a deleted endpoint.** Writers must enforce this (see
  [Deleting vertices](#deleting-vertices)). Readers may rely on it.

### Edge identity across adj lists

v1 has no edge id, and this draft does not add one. Edges are identified by value: two edges
are the same if they have the same source, destination and property values. Property values
are compared by bitwise equality, so NaN equals NaN and null equals null.

When a writer deletes or updates an edge it found in one adj list, it must apply the same
change to one matching edge in every other adj list. If there are several identical parallel
edges, any one of them may be chosen: the resulting multiset is the same.

The lookup is cheap because the matching edge in the other layout belongs to a known part (the
part of its other endpoint), and the ordered layouts have offsets.

## Scan plan

libgraphar exposes snapshot resolution as a scan plan. A query against a snapshot asks for a
type, a set of property groups, an adj list (for edges) and an optional range of vertex chunks
or parts. The answer is a list of **fragments**:

```text
VertexFragment {
  chunk k, first_id = k*cs, width
  files: map<group, path | null>      # null = all nulls
  deleted_rows: path to DV | null
}

EdgeFragment {
  part p, level, row_count
  adj_files: [path]                    # edge chunks of the level, in order
  group_files: map<group, [path]>      # row-aligned with adj_files
  offset_file: path | null             # ordered adj lists only
  deleted_rows: path to DV | null
}
```

Engines read the listed files with their own readers, apply the DVs and combine fragments
according to [Logical content](#logical-content-of-a-snapshot). For a snapshot without deltas,
the plan has exactly one fragment per chunk or part, and every assumption a v1 reader makes
still holds.

In duckdb-graphar, the scan plan replaces three places: `GraphScanLayout::GetGroupPath`
(data files), `OffsetReader::ReadChunk` (offsets) and `GraphArCounts` (counts).

## Deletion vectors

- A DV is a Parquet file with one non-null `int64` column, `row`, sorted in ascending order
  with no duplicates.
- For a vertex chunk, positions are row indexes inside the chunk. For a level, positions are
  indexes into the level's row space (across its edge chunks).
- DVs are immutable. A new deletion writes a new DV that contains the union of the old and new
  positions.

*A roaring bitmap in a Puffin-style container (as in Iceberg v3) is a possible later
optimization. The plain Parquet form needs no new dependency.*

## Operations

This table defines how each logical operation maps to physical changes. All files are written
before the commit.

| Operation | Physical change |
|-----------|-----------------|
| Insert vertices of `T` | Allocate ids from `vertex_count`. Rewrite the last, partial chunk with the new rows appended (copy-on-write), then write new chunks. Edge files are not touched. |
| Update vertex properties | Copy-on-write: rewrite the files of the changed groups for every affected chunk. Other groups and the DV are not touched. |
| Delete vertices | Write a new `vertex_dv` for each affected chunk. See [Deleting vertices](#deleting-vertices). |
| Insert edges | For each declared adj list, write one new level for each touched part. |
| Delete edges | For each declared adj list, write a new DV for each affected level. |
| Update edge properties | Delete the edge, then insert it with the new values, in the same commit. |
| DDL | See [DDL](#ddl). |
| Compact | See [Compaction](#compaction). |

### Deleting vertices

- `DELETE` of a vertex that still has live edges must fail. The writer checks the vertex's
  degree in every edge type where its type is the source or the destination.
- `DETACH DELETE` deletes those edges in the same commit, in every adj list.

### DDL

- **Create a type:** write a new schema copy and an empty type entry.
- **Drop a type:** write a new schema copy and remove the type entry. Dropping a vertex type
  requires that no edge type references it.
- **Add a property group:** write a new schema copy. No data files are written, because
  missing group files read as nulls. A non-nullable group cannot be added to a non-empty type.
- **Drop a property group:** write a new schema copy and drop the group's manifest entries.
- Renaming and changing types are out of scope for this draft.

## Commit protocol

### Primitive

A commit needs exactly one atomic conditional operation of the storage: **create a file if it
does not exist**.

| Storage | Primitive |
|---------|-----------|
| POSIX file system | Write a temporary file, then `link(tmp, target)` (fails with `EEXIST`), or `renameat2(..., RENAME_NOREPLACE)` on Linux. |
| S3 | `PutObject` with `If-None-Match: *`. |
| GCS | Upload with `ifGenerationMatch=0`. |
| Azure Blob | Upload with `If-None-Match: *`. |
| HDFS | `rename`, which fails if the target exists. |

*This is the protocol of Iceberg's file-system tables (`v<N+1>.metadata.json` plus
`version-hint.text`) and of Delta Lake's log. Iceberg's catalog tables instead perform a
compare-and-swap on a pointer stored in a catalog. A plain `rename()` of a `HEAD` file is
atomic but unconditional, so two concurrent writers would silently lose one commit.*

libgraphar defines this as an interface, so a catalog can implement it later:

```cpp
// Returns OK, or Conflict if snapshot n+1 already exists.
Status Commit(int64_t base_snapshot, const SnapshotFile& next);
```

### Steps

A writer:

1. Picks a base snapshot `n` (usually the one its transaction started from).
2. Writes data files, DVs, manifests and (for DDL) a schema copy, all under unique names.
3. Creates `_graphar/snapshots/<n+1>.yml` with the primitive.
4. On success, overwrites `_graphar/HEAD` with `n+1` (best effort; it is only a hint).
5. On conflict:
   1. reads every snapshot from `n+1` up to the current one;
   2. validates its changes against them (see [Conflicts](#conflicts));
   3. if they still apply, rebuilds the manifests it changed on top of the newest snapshot
      `m`, and retries step 3 with `m+1`. Data files and DVs are reused.
   4. otherwise aborts. The engine reports a conflict to the user.

### Finding the latest snapshot

A reader reads `HEAD` (if present) as `h`, then checks whether `h+1`, `h+2`, … exist until one
is missing. A missing or stale `HEAD` only costs extra existence checks. Listing
`_graphar/snapshots/` is never required for correctness.

### Isolation

A transaction reads one snapshot from start to end (snapshot isolation). Its own uncommitted
writes are files that are not referenced by any snapshot yet. The scan plan of a transaction
includes them, so the transaction reads its own writes.

## Conflicts

Validation compares the writer's changes with the changes of every snapshot committed after
its base. Granularity is `(type, vertex chunk or part, adj list)`.

| My change | Concurrent change | Result |
|-----------|-------------------|--------|
| Insert vertices of `T` | Insert vertices of `T` | **Conflict.** Both allocated the same ids. |
| Insert vertices of `T` (rewrites the last chunk) | Copy-on-write of the last chunk | **Conflict.** Both rewrote the same files. |
| Insert vertices of `T` | Delete vertices of `T` | No conflict. DVs are row-aligned and survive the rewrite. |
| Copy-on-write of chunk `k` | Copy-on-write of the same chunk and group | **Conflict.** |
| Copy-on-write of chunk `k` | New `vertex_dv` of chunk `k` | **Conflict** if the updated rows intersect the deleted rows, otherwise no conflict. |
| Delete vertices | Delete vertices in the same chunk | No conflict. The DVs are merged (union) on retry. |
| Insert edges into part `p` | Insert edges into part `p` | No conflict. Levels are only added. |
| Insert edges | Delete one of their endpoints (either order) | **Conflict.** Otherwise the invariant "no live edge has a deleted endpoint" breaks. |
| Delete edges in level `L` | Delete edges in level `L` | No conflict. The DVs are merged (union) on retry. |
| Delete edges in level `L` | Compaction that removed `L` | **Conflict.** |
| Insert vertex with key `K` | Insert vertex with key `K` | **Conflict** (see [Primary keys](#primary-keys)). |
| DDL on `T` | Any change on `T` | **Conflict.** |

Most retries need only new manifests. Inserting edges never conflicts with inserting edges,
which is the common case for ingestion.

### Primary keys

A property marked `is_primary` must be unique among the live vertices of its type. Writers
enforce this. During validation, a writer checks its new keys against the key columns of the
vertex files added by the snapshots committed after its base. No index is needed, because
those files are only the concurrent deltas.

## Compaction

Compaction is an ordinary commit with `operation: compact`. It rewrites the levels of one
`(edge type, adj list, part)` into one level, applying the DVs. It can also sort neighbors and
fill in the offsets for the full chunk width. Compaction does not change the multiset of
edges, so it may compact one adj list without touching the others.

Engines trigger compaction through their own commands (for example `CHECKPOINT` in DuckDB and
Ladybug), with a policy such as "more than N levels in a part".

## Archives (v1 view)

The v1 head `<name>.graph.yml` always describes a consistent snapshot:

- **Snapshot 0.** At the start, it is the original v1 dataset, which is snapshot 0.
- **Later archives.** A snapshot can be published as a new archive if, for every type:
  - it has no `vertex_dv` and no `edge_dv`;
  - every part of every adj list has exactly one level;
  - all files of each property group and each adj list are in one directory, with v1 names.

Compaction produces single-level parts, but under unique file names. To publish an archive, a
writer therefore copies (or, on a local file system, hard-links) the files of every changed
property group and adj list into a fresh directory with v1 names. It then writes new v1
information files and count files, and
atomically renames the new `<name>.graph.yml` over the old one. A v1 reader that already
opened the old head keeps reading valid files, because files are only deleted by
[expiry](#expiry).

**Path composition limits reuse.** In v1:
- `vertex_count` lives at the vertex type prefix, and `edge_count<p>` and offsets live at the
  adj list prefix;
- the path of a data file is `graph prefix + type prefix + group prefix + chunk<k>`.

So when a type's counts change, the archive needs a new type prefix. Unchanged groups of that
type then have to be either copied (or hard-linked on a local file system) under the new
prefix, or referenced with relative group prefixes such as `../person/firstName_lastName/`.
Whether v1 readers (C++, Java, Spark, PySpark) accept `..` in a prefix must be checked first.

## Expiry

`expire_snapshots(keep_last, older_than)` deletes snapshot files that are no longer retained,
then deletes data files, DVs, manifests and schema copies that are not referenced by any
retained snapshot or by the current archive. Files of the current archive are never deleted.
Expiry must not race with readers that pinned an expired snapshot; this draft leaves that to
the operator, as Iceberg does (choose `older_than` longer than the longest query).

## Adopting a v1 dataset

`init` turns a v1 dataset into a v2 dataset without copying data:

1. Read the v1 information files and count files.
2. Write a schema copy and one manifest per type that lists the existing v1 files (one level
   per part).
3. Create snapshot 0 with `archive: true`.

Known v1 quirks must be handled when building the manifests:

- **Empty vertex chunks or parts:** a part without files has no level.
- **Missing offset files** of empty parts: no level, so no offset is needed.
- **Neighbor order:** unspecified in v1 and in v2, so v1 files need no re-sorting.

## Types

v2 uses the v1 data types unchanged. Engines must map their types to the GraphAr types and
reject the others, for example `HUGEINT` and `DECIMAL` in DuckDB, or unsigned and 16-bit
integers in Ladybug.

## Open questions

1. **Manifest format.** Parquet manifests can be read by every engine and filtered by part,
   but are harder to inspect by hand than YAML. Is this the right trade-off?
2. **Vertex id reuse and renumbering.** Ids of deleted vertices are never reused, so a type
   with heavy churn keeps growing. A rewrite operation that renumbers vertices (and rewrites
   all edges of the type) would start a new base. Is it needed for the first version?
3. **Relative prefixes for archives.** Do the v1 readers accept `..` in group prefixes, or do
   archives copy unchanged groups?
4. **Cross-adj-list edge identity by value.** Is value-based identity enough, or should v2 add
   a hidden edge id column (cost: one `int64` per edge and per adj list, plus id allocation
   that conflicts between concurrent appenders)?
5. **Unordered adj lists only.** An edge type with only unordered adj lists has no offsets.
   Deleting one edge then needs a scan of the whole part. Is that acceptable?
6. **Cost of small vertex inserts.** Inserting one vertex rewrites the last chunk of every
   property group of its type (up to `cs` rows). For interactive workloads (for example LDBC
   inserts) vertex levels, like edge levels, may be needed later.
7. **Expiry vs. long readers.** Should snapshots carry a reader lease, or is `older_than`
   enough?
