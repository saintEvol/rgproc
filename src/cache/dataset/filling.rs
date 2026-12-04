use crate::cache::table::LocalTable;

/// That a fill of the view is reading keys from behind the dataset, from when this
/// begins until it goes, however the fill goes.
///
/// While one is under way, what removes a key from the view is kept: the fill may have
/// read that key before, and must not bring it back. The fill reads for the view that
/// was when it began; into a view that started over since, it takes nothing.
pub(super) struct Filling<'a> {
    table: &'a LocalTable,
    /// Which view of the dataset the fill reads for.
    pub(super) generation: u64,
}

impl<'a> Filling<'a> {
    pub(super) fn begin(table: &'a LocalTable) -> Self {
        Self {
            table,
            generation: table.fill_begun(),
        }
    }
}

impl Drop for Filling<'_> {
    fn drop(&mut self) {
        self.table.fill_ended(self.generation);
    }
}
