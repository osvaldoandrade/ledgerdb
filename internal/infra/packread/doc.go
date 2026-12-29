// Package packread reads objects from git pack files without loading the
// pack indexes into memory.
//
// go-git decodes every .idx of a repository, and builds an offset→hash map of
// every packed object, the first time a process reads (or asks for the
// existence of) one packed object. A process that reads or writes one
// document therefore pays O(objects in the repository) in time and memory,
// and that cost grows with every write the database ever had. This package
// looks an object up with a binary search over the .idx on disk (positioned
// reads, the way git searches its mapped index) and inflates only the
// requested object and its delta bases, so a lookup costs O(log n) and
// opening a repository costs nothing, whatever its age.
//
// What it reads (gitformat-pack(5)); the file that parses each part lays it
// out in full:
//   - The pack index, version 2 (idx.go): a fan-out table that narrows an id
//     to the index positions of the ids sharing its first byte, the sorted
//     ids, the CRC-32 of each entry, and the pack offset of each entry in a
//     31-bit table with a 64-bit overflow table.
//   - The pack, version 2 or 3 (pack.go): entries made of a header (a type
//     and an inflated size, in a variable-length integer) and a zlib stream.
//     An entry is a whole commit, tree, blob or tag, or a delta against a
//     base: an OFS_DELTA names its base by a distance back in the same pack,
//     a REF_DELTA by object id, in any pack.
//   - Deltas (pack.go, applyDelta): the sizes of the base and the target,
//     then instructions that copy ranges of the base or insert literal bytes.
//
// The reader trusts the pack index like git and go-git do: objects are not
// rehashed on read, but every inflated stream is checked against its
// declared size and zlib checksum, and every offset and delta instruction is
// bounds checked. Corrupt or unsupported data yields an error so callers can
// fall back to another reader.
//
// Errors: ErrNotFound when no pack holds the object; ErrUnsupported for data
// this reader leaves to another reader; an error that IsCorrupt matches for
// damaged data. An error is never two of them at once. The git adapter
// (internal/infra/gitrepo) takes ErrNotFound for "not stored" and hands any
// other error to go-git, which reads the object its own way, so a damaged
// pack must never pass for a missing object.
//
// Concurrency: a Reader is safe for concurrent use and serializes its
// lookups; ReadIndexEntries opens its own file. Separate Readers share
// nothing but the files they read.
package packread
