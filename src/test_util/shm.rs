//! Helpers for tests of code that reads or writes segments. Tool tests
//! take and return record batches and need none of these.

use crate::arrow_ipc::{decode_stream, map_shm};
use crate::protocol::Response;
use crate::shm::SharedMemory;
use arrow::datatypes::SchemaRef;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;

/// Generate a unique shm name using prefix, PID, and an atomic counter.
/// Uses a counter instead of a timestamp to keep names under the macOS
/// POSIX shm 31-character limit. PID prevents collisions across concurrent
/// test processes; the counter prevents collisions within a process.
pub fn unique_shm_name(prefix: &str) -> String {
    use std::sync::atomic::{AtomicU32, Ordering};
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    format!("/{prefix}-{pid}-{n}")
}

/// Write an Arrow RecordBatch as IPC stream into a new shared memory region.
///
/// The returned `SharedMemory` holds the mapping open. The shm segment is
/// unlinked on drop, so keep the return value alive as long as readers need it.
pub fn write_arrow_to_shm(name: &str, batch: &RecordBatch) -> SharedMemory {
    write_batches_to_shm(name, std::slice::from_ref(batch))
}

/// Write record batches, which share a schema, as one Arrow IPC stream
/// into a new shared memory region (see `write_arrow_to_shm`).
pub fn write_batches_to_shm(name: &str, batches: &[RecordBatch]) -> SharedMemory {
    write_stream_to_shm(name, &batches[0].schema(), batches)
}

/// Write a stream of `schema` holding `batches`, possibly none, into a
/// new shared memory region (see `write_arrow_to_shm`).
pub fn write_stream_to_shm(
    name: &str,
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> SharedMemory {
    let mut ipc_buf = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut ipc_buf, schema).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
    }

    let mut shm = SharedMemory::create(name, ipc_buf.len()).unwrap();
    shm.as_mut_slice()[..ipc_buf.len()].copy_from_slice(&ipc_buf);
    shm
}

/// Every output of a response, in order, as (label, its one record
/// batch); each segment is read, then unlinked.
pub fn take_outputs(response: &Response) -> Vec<(String, RecordBatch)> {
    response
        .shm_outputs
        .iter()
        .map(|out| {
            let mut batches = read_arrow_from_shm(&out.name, out.size);
            let _ = SharedMemory::unlink(&out.name);
            assert_eq!(batches.len(), 1, "{}", out.name);
            (out.label.clone(), batches.remove(0))
        })
        .collect()
}

/// Read every record batch of the Arrow IPC stream in a segment through
/// the production read path (`map_shm`, then `decode_stream`), so a
/// test reads with the decoder the daemon uses. `size` is the data's
/// byte count: `holder.len()` for a segment `write_arrow_to_shm` wrote,
/// `ShmOutput::size` for an output segment.
pub fn read_batches_from_shm(name: &str, size: usize) -> Result<Vec<RecordBatch>, String> {
    decode_stream(map_shm(name, size)?)
}

/// `read_batches_from_shm`, which must succeed.
pub fn read_arrow_from_shm(name: &str, size: usize) -> Vec<RecordBatch> {
    read_batches_from_shm(name, size).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn test_arrow_shm_roundtrip() {
        let name = unique_shm_name("test-util-rt");

        let schema = Arc::new(Schema::new(vec![
            Field::new("col_a", DataType::Utf8, false),
            Field::new("col_b", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["x", "y", "z"])),
                Arc::new(StringArray::from(vec!["1", "2", "3"])),
            ],
        )
        .unwrap();

        let holder = write_arrow_to_shm(&name, &batch);

        let batches = read_arrow_from_shm(&name, holder.len());
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
        assert_eq!(batches[0].num_columns(), 2);

        let col_a = batches[0]
            .column_by_name("col_a")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col_a.value(0), "x");
        assert_eq!(col_a.value(2), "z");

        let _ = SharedMemory::unlink(&name);
    }
}
