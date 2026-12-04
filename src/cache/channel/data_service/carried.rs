use crate::cache::ChangeBatch;

/// The changes one answer carries: as many whole batches as take about `bound` bytes
/// on the channel, and one batch at least.
///
/// What a batch takes is said by [`ChangeBatch::wire_bytes`], which never says less
/// than is encoded: an answer never grows past what the channel carries, whatever the
/// size of the keys and values in it.
pub(super) fn carried(mut batches: Vec<ChangeBatch>, bound: usize) -> Vec<ChangeBatch> {
    let mut bytes = 0;
    let mut carried = 0;
    for batch in &batches {
        bytes += batch.wire_bytes();
        if bytes > bound && carried > 0 {
            break;
        }
        carried += 1;
    }
    batches.truncate(carried);
    batches
}
